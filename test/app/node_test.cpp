// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/admin.hpp"
#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"
#include "oeme/app/witness.hpp"

#include "oeme/client/client.hpp"

#include "oeme/config/reference.hpp"
#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/common/crc32.hpp"
#include "oeme/core/common/failpoint.hpp"
#include "oeme/core/common/wall_clock.hpp"
#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/shipper.hpp"

#include "support/ports.hpp"
#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstdio>
#include <cstddef>
#include <cstring>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::app {

void shipper_metrics(std::string& text, const core::JournalShipper::Counters& c);

namespace {

using namespace std::chrono_literals;
using core::OrderCommandType;

constexpr std::int32_t kSpot = 240;
constexpr std::int32_t kFutures = 300;

config::ReferenceData reference() {
    config::ReferenceData data;
    config::ReferenceSymbol spot;
    spot.spec = core::CoreSymbolSpecification{.base_scale_k = 100,
                                              .quote_scale_k = 10,
                                              .taker_fee = 2,
                                              .maker_fee = 1,
                                              .symbol_id = kSpot,
                                              .base_currency = 11,
                                              .quote_currency = 15};
    data.symbols.push_back(spot);
    config::ReferenceSymbol futures;
    futures.spec = core::CoreSymbolSpecification{.base_scale_k = 1,
                                                 .quote_scale_k = 1,
                                                 .taker_fee = 1,
                                                 .margin_buy = 2'200,
                                                 .margin_sell = 3'210,
                                                 .symbol_id = kFutures,
                                                 .base_currency = 11,
                                                 .quote_currency = 15,
                                                 .type = core::SymbolType::FUTURES_CONTRACT};
    futures.status = "HALTED";
    futures.shard = 1;
    data.symbols.push_back(futures);
    data.account_classes.push_back(config::ReferenceAccountClass{.id = 3, .max_orders = 5});
    data.accounts.push_back(config::ReferenceAccounts{.uid = 100, .count = 4});
    data.accounts.push_back(config::ReferenceAccounts{.uid = 500, .count = 2, .account_class = 3});
    data.deposits.push_back(
        config::ReferenceDeposit{.uid = 100, .count = 4, .currency = 15, .amount = 1'000});
    return data;
}

std::uint16_t free_port() {
    return oeme::test::reserve_port();
}

config::NodeConfig node_config(const std::filesystem::path& dir) {
    config::NodeConfig c;
    c.core.risk.margin_trading_enabled = true;
    c.core.matching.margin_trading_enabled = true;
    c.pipeline.matching_shards = 2;
    c.pipeline.journaling_enabled = true;
    c.pipeline.group_commit = true;
    c.pipeline.ring_buffer_size = 1'024;
    c.pipeline.msgs_in_group_limit = 64;
    c.journal_dir = dir.string();
    c.snapshot_interval_s = 0;
    return c;
}

using Running = oeme::test::RunningNode;

std::string text_of(const std::filesystem::path& file) {
    std::ifstream in{file};
    std::stringstream text;
    text << in.rdbuf();
    return text.str();
}

TEST(LifecycleLog, ALineIsOneJsonObjectWithTheTimeTheNodeTheRoleAndTheEvent) {
    EXPECT_EQ(LifecycleLog::line(1'765'000'000'123, "venue", "PRIMARY", "snapshot",
                                 {{"id", 7}, {"why", "at_stop"}}),
              "{\"time\":\"2025-12-06T05:46:40.123Z\",\"node\":\"venue\",\"role\":\"PRIMARY\","
              "\"event\":\"snapshot\","
              "\"id\":7,\"why\":\"at_stop\"}\n");
    EXPECT_EQ(
        LifecycleLog::line(0, "n", "", "halted", {{"why", "a \"quoted\"\\ \n\x01 why"}}),
        "{\"time\":\"1970-01-01T00:00:00.000Z\",\"node\":\"n\",\"role\":\"\",\"event\":\"halted\","
        "\"why\":\"a \\\"quoted\\\"\\\\ \\n\\u0001 why\"}\n");
}

TEST(LifecycleLog, WritesEachLineWholeAndCountsThem) {
    oeme::test::TempFolder folder{"lifecycle"};
    const auto path = folder.path() / "log";
    std::FILE* file = std::fopen(path.c_str(), "w");
    {
        LifecycleLog log{"venue", file};
        log.set_role("STANDBY");
        log.event("following", {{"epoch", 3}});
        log.event("promoted");
        EXPECT_EQ(log.lines(), 2U);
    }
    std::fclose(file);
    const std::string text = text_of(path);
    EXPECT_NE(text.find("\"role\":\"STANDBY\",\"event\":\"following\",\"epoch\":3}\n"),
              std::string::npos)
        << text;
    EXPECT_EQ(std::ranges::count(text, '\n'), 2);
}

TEST(PrimaryNode, ABadOperatorsFileStopsTheStart) {
    oeme::test::TempFolder folder{"node_operators"};
    config::NodeConfig c = node_config(folder.path() / "data");
    const std::filesystem::path path = folder.path() / "operators";
    {
        std::ofstream out{path};
        out << "1000 41 alice\n1001 41 bob\n";
    }
    std::filesystem::permissions(path, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write);
    c.admin_operators = path.string();
    {
        Running node{c, reference(), folder.path() / "log1"};
        EXPECT_EQ(node.exit(), kExitCannotStart);
    }
    std::string log = text_of(folder.path() / "log1");
    EXPECT_NE(log.find("\"event\":\"cannot_start\""), std::string::npos) << log;
    EXPECT_NE(log.find("admin.operators: " + path.string()
                       + ": line 2: operator id 41 is listed on line 1 too: one operator, one uid"),
              std::string::npos)
        << log;
    EXPECT_EQ(log.find("\"event\":\"serving\""), std::string::npos) << log;

    c.admin_operators = (folder.path() / "none").string();
    {
        Running node{c, reference(), folder.path() / "log2"};
        EXPECT_EQ(node.exit(), kExitCannotStart);
    }
    log = text_of(folder.path() / "log2");
    EXPECT_NE(log.find("admin.operators: " + c.admin_operators + ": cannot be read"),
              std::string::npos)
        << log;

    {
        std::ofstream out{path, std::ios::trunc};
        out << "1000 41 alice\n1001 42 bob\n";
    }
    c.admin_operators = path.string();
    {
        Running node{c, reference(), folder.path() / "log3"};
        ASSERT_TRUE(node.logged("serving")) << text_of(folder.path() / "log3");
        EXPECT_EQ(node.stop(), kExitStopped);
    }
    log = text_of(folder.path() / "log3");
    EXPECT_NE(log.find("\"event\":\"admin_listening\""), std::string::npos) << log;
    EXPECT_NE(log.find("\"operators\":2"), std::string::npos) << log;
}

TEST(NodeExit, AFencedCoreIsHaltedAndAnyOtherFailureIsOneARestartRecovers) {
    const auto failure = [](std::string what) {
        return core::StageFailure{.failed = true, .sequence = 7, .what = std::move(what)};
    };
    EXPECT_EQ(
        exit_code_for(failure("replication: the witness gave the role to a newer epoch; fenced")),
        kExitHalted);
    EXPECT_EQ(exit_code_for(failure("replication: told of a newer epoch; fenced")), kExitHalted);
    EXPECT_EQ(exit_code_for(failure("journal: a write failed")), kExitFailed);
    EXPECT_EQ(exit_code_for(failure("replication: no standby while stopping")), kExitFailed);
    EXPECT_EQ(exit_code_for(failure("fenced; the journal's disk is full")), kExitFailed);
    EXPECT_NE(kExitFailed, kExitHalted);
    EXPECT_NE(kExitFailed, kExitCannotStart);
}

TEST(ReferenceCommands, MoveASymbolToShardZeroAndLeaveOneWithNoShard) {
    config::ReferenceData data = reference();
    data.symbols[0].shard = 0;
    std::vector<std::pair<std::int32_t, std::int64_t>> moves;
    for (const core::OrderCommand& cmd : reference_commands(data, 1)) {
        if (cmd.command == OrderCommandType::MOVE_SYMBOL) {
            moves.emplace_back(cmd.symbol, cmd.size);
        }
    }
    EXPECT_EQ(moves,
              (std::vector<std::pair<std::int32_t, std::int64_t>>{{kSpot, 0}, {kFutures, 1}}));
    data.symbols[0].shard = -1;
    data.symbols[1].shard = -1;
    for (const core::OrderCommand& cmd : reference_commands(data, 1)) {
        EXPECT_NE(cmd.command, OrderCommandType::MOVE_SYMBOL);
    }
}

TEST(ReferenceCommands, AreTheSymbolsTransferThenStatusesShardsClassesAccountsAndDeposits) {
    const std::vector<core::OrderCommand> commands = reference_commands(reference(), 42);
    std::vector<OrderCommandType> types;
    for (const core::OrderCommand& cmd : commands) {
        EXPECT_EQ(cmd.timestamp, 42);
        if (types.empty() || types.back() != cmd.command) {
            types.push_back(cmd.command);
        }
    }
    EXPECT_EQ(types, (std::vector<OrderCommandType>{
                         OrderCommandType::BINARY_DATA_COMMAND, OrderCommandType::SET_SYMBOL_STATUS,
                         OrderCommandType::MOVE_SYMBOL, OrderCommandType::SET_ACCOUNT_CLASS_RULES,
                         OrderCommandType::ADD_USER, OrderCommandType::SET_ACCOUNT_CLASS,
                         OrderCommandType::ADD_USER, OrderCommandType::SET_ACCOUNT_CLASS,
                         OrderCommandType::BALANCE_ADJUSTMENT}));
    const auto first = [&](OrderCommandType type) {
        return *std::ranges::find(commands, type, &core::OrderCommand::command);
    };
    const auto frames = std::ranges::count(commands, OrderCommandType::BINARY_DATA_COMMAND,
                                           &core::OrderCommand::command);
    EXPECT_EQ(commands[static_cast<std::size_t>(frames) - 1].symbol, -1);
    EXPECT_EQ(commands[0].symbol, frames == 1 ? -1 : 0);
    EXPECT_EQ(first(OrderCommandType::SET_SYMBOL_STATUS).symbol, kFutures);
    EXPECT_EQ(first(OrderCommandType::SET_SYMBOL_STATUS).size,
              core::to_code(core::SymbolStatus::HALTED));
    EXPECT_EQ(first(OrderCommandType::MOVE_SYMBOL).symbol, kFutures);
    EXPECT_EQ(first(OrderCommandType::MOVE_SYMBOL).size, 1);
    const core::OrderCommand rules = first(OrderCommandType::SET_ACCOUNT_CLASS_RULES);
    EXPECT_EQ(rules.symbol, 3);
    EXPECT_EQ(rules.order_id, -1);
    EXPECT_EQ(rules.size, 5);
    EXPECT_EQ(rules.reserve_bid_price, core::to_code(core::AccountMode::TRADE));
    EXPECT_EQ(
        std::ranges::count(commands, OrderCommandType::ADD_USER, &core::OrderCommand::command), 6);
    const core::OrderCommand klass = first(OrderCommandType::SET_ACCOUNT_CLASS);
    EXPECT_EQ(klass.uid, 500);
    EXPECT_EQ(klass.size, 3);
    std::vector<std::int64_t> transactions;
    for (const core::OrderCommand& cmd : commands) {
        if (cmd.command == OrderCommandType::BALANCE_ADJUSTMENT) {
            EXPECT_EQ(cmd.symbol, 15);
            EXPECT_EQ(cmd.price, 1'000);
            transactions.push_back(cmd.order_id);
        }
    }
    EXPECT_EQ(transactions, (std::vector<std::int64_t>{1, 2, 3, 4}));
}

TEST(ReferenceCommands, AreCheckedAgainstTheConfiguration) {
    config::NodeConfig c;
    c.pipeline.matching_shards = 1;
    const std::vector<std::string> errors = reference_errors(c, reference());
    EXPECT_EQ(errors, (std::vector<std::string>{
                          "symbol 300: a futures contract needs core.margin_trading",
                          "symbol 300: shard 1 is not one of the 1 matching shards"}));
    c.core.risk.margin_trading_enabled = true;
    c.pipeline.matching_shards = 2;
    EXPECT_TRUE(reference_errors(c, reference()).empty());
}

TEST(ReferenceCommands, UnderTheProductionProfileReferenceDataWithoutABandIsRefused) {
    config::NodeConfig c;
    c.core.risk.margin_trading_enabled = true;
    c.pipeline.matching_shards = 2;
    config::ReferenceData data = reference();
    ASSERT_EQ(data.symbols[0].status, "TRADING");
    ASSERT_EQ(data.symbols[0].spec.band_bps, 0);
    EXPECT_TRUE(reference_errors(c, data).empty());

    c.profile = "production";
    std::vector<std::string> errors = reference_errors(c, data);
    ASSERT_EQ(errors.size(), 1U);
    EXPECT_EQ(errors[0].rfind("symbol " + std::to_string(kSpot) + ": band_bps 0", 0), 0U)
        << errors[0];

    data.symbols[0].spec.band_bps = 1'000;
    EXPECT_TRUE(reference_errors(c, data).empty());
    data.symbols[0].halt_bps = 500;
    c.tick_ms = 0;
    errors = reference_errors(c, data);
    ASSERT_EQ(errors.size(), 1U);
    EXPECT_NE(errors[0].find("halt_bps set while node.tick_ms is 0"), std::string::npos)
        << errors[0];
    c.tick_ms = 100;
    EXPECT_TRUE(reference_errors(c, data).empty());
}

std::map<std::int32_t, KnownSymbol> known_of(const config::ReferenceData& data) {
    std::map<std::int32_t, KnownSymbol> known;
    for (const config::ReferenceSymbol& symbol : data.symbols) {
        known[symbol.spec.symbol_id] = KnownSymbol{.spec = symbol.spec};
    }
    return known;
}

TEST(ReferenceChange, TheSameFileChangesNothing) {
    const ReferenceChange change = reference_change(known_of(reference()), reference(), 7);
    EXPECT_TRUE(change.added.symbols.empty());
    EXPECT_TRUE(change.refused.empty());
    EXPECT_TRUE(change.delisted.empty());
    EXPECT_TRUE(change.halts.empty());
    EXPECT_TRUE(change.missing.empty());
    EXPECT_TRUE(change.commands.empty()) << "accounts and deposits are not read again";
}

TEST(ReferenceChange, ANewSymbolIsAddedAsAtTheStartAndAChangedOneRefusedByName) {
    config::ReferenceData file = reference();
    file.symbols[1].spec.taker_fee = 9;
    file.symbols[1].spec.margin_buy = 1;
    config::ReferenceSymbol added = file.symbols[0];
    added.spec.symbol_id = 241;
    added.status = "AUCTION";
    added.halt_bps = 150;
    added.halt_auction_s = 30;
    file.symbols.push_back(added);

    const ReferenceChange change = reference_change(known_of(reference()), file, 7);
    ASSERT_EQ(change.added.symbols.size(), 1U);
    EXPECT_EQ(change.added.symbols[0].spec.symbol_id, 241);
    EXPECT_TRUE(change.added.accounts.empty());
    EXPECT_EQ(change.refused,
              (std::vector<std::string>{
                  "symbol 300: taker_fee, margin_buy changed; refused, nothing done for it"}));
    std::vector<OrderCommandType> types;
    for (const core::OrderCommand& cmd : change.commands) {
        EXPECT_EQ(cmd.timestamp, 7);
        if (types.empty() || types.back() != cmd.command) {
            types.push_back(cmd.command);
        }
    }
    EXPECT_EQ(types, (std::vector<OrderCommandType>{OrderCommandType::BINARY_DATA_COMMAND,
                                                    OrderCommandType::SET_SYMBOL_STATUS,
                                                    OrderCommandType::SET_VOLATILITY_HALT}));
    const core::OrderCommand& halt = change.commands.back();
    EXPECT_EQ(halt.symbol, 241);
    EXPECT_EQ(halt.price, 150);
    EXPECT_EQ(halt.size, 30'000'000'000);
    EXPECT_EQ(halt.order_id, 0);
}

TEST(ReferenceChange, DelistingHaltsAndMissingSymbols) {
    config::ReferenceData file = reference();
    file.symbols[0].status = "DELISTED";
    file.symbols[1].halt_bps = 200;
    file.symbols[1].halt_reference_s = 60;
    std::map<std::int32_t, KnownSymbol> known = known_of(reference());
    known[999] = KnownSymbol{.spec = reference().symbols[0].spec};
    known[999].spec.symbol_id = 999;

    const ReferenceChange change = reference_change(known, file, 7);
    EXPECT_EQ(change.delisted, (std::vector<std::int32_t>{kSpot}));
    EXPECT_EQ(change.halts, (std::vector<std::int32_t>{kFutures}));
    EXPECT_EQ(change.missing, (std::vector<std::int32_t>{999}));
    ASSERT_EQ(change.commands.size(), 3U);
    EXPECT_EQ(change.commands[0].command, OrderCommandType::SET_SYMBOL_STATUS);
    EXPECT_EQ(change.commands[0].size, core::to_code(core::SymbolStatus::DELISTED));
    EXPECT_EQ(change.commands[1].command, OrderCommandType::CANCEL_SYMBOL_ORDERS);
    EXPECT_EQ(change.commands[1].symbol, kSpot);
    EXPECT_EQ(change.commands[2].command, OrderCommandType::SET_VOLATILITY_HALT);
    EXPECT_EQ(change.commands[2].price, 200);
    EXPECT_EQ(change.commands[2].order_id, 60'000'000'000);

    known[kSpot].delisted = true;
    EXPECT_TRUE(reference_change(known, file, 7).delisted.empty());
    file.symbols[0].status = "TRADING";
    const ReferenceChange back = reference_change(known, file, 7);
    ASSERT_EQ(back.refused.size(), 1U);
    EXPECT_NE(back.refused[0].find("DELISTED is never left"), std::string::npos) << back.refused[0];
}

TEST(ReferenceChange, SpecDifferencesNameEveryFieldByItsFileName) {
    const core::CoreSymbolSpecification was = reference().symbols[1].spec;
    core::CoreSymbolSpecification to = was;
    EXPECT_TRUE(spec_differences(was, to).empty());
    to.price_tick = 5;
    to.group = 2;
    to.base_scale_k = 3;
    EXPECT_EQ(spec_differences(was, to),
              (std::vector<std::string>{"base_scale", "price_tick", "group"}));
}

TEST(ReferenceCommands, AHaltInTheFileIsSetAfterTheSymbolsShard) {
    config::ReferenceData data = reference();
    data.symbols[0].halt_bps = 75;
    data.symbols[0].halt_auction_s = 2;
    data.symbols[0].halt_reference_s = 3;
    const std::vector<core::OrderCommand> commands = reference_commands(data, 1);
    const auto halt = std::ranges::find(commands, OrderCommandType::SET_VOLATILITY_HALT,
                                        &core::OrderCommand::command);
    ASSERT_NE(halt, commands.end());
    EXPECT_EQ(halt->symbol, kSpot);
    EXPECT_EQ(halt->price, 75);
    EXPECT_EQ(halt->size, 2'000'000'000);
    EXPECT_EQ(halt->order_id, 3'000'000'000);
    EXPECT_EQ(std::ranges::count(commands, OrderCommandType::SET_VOLATILITY_HALT,
                                 &core::OrderCommand::command),
              1);
}

constexpr std::string_view kReloadedReference = R"(
[[symbol]]
id = 240
base_currency = 11
quote_currency = 15
base_scale = 100
quote_scale = 10
taker_fee = 2
maker_fee = 1
halt_bps = 100
halt_auction_s = 5

[[symbol]]
id = 300
type = "FUTURES_CONTRACT"
base_currency = 11
quote_currency = 15
base_scale = 1
quote_scale = 1
taker_fee = 7
margin_buy = 2200
margin_sell = 3210
shard = 1

[[symbol]]
id = 241
base_currency = 11
quote_currency = 15
base_scale = 100
quote_scale = 10
taker_fee = 2
maker_fee = 1
)";

TEST(PrimaryNode, ReloadsItsReferenceFileAddingASymbolThatThenTradesAndRefusingAChange) {
    oeme::test::TempFolder folder{"node_reload"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.admin = true;
    c.reference = (folder.path() / "reference.toml").string();
    std::ofstream{c.reference} << "# replaced below\n";

    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{c, reference(), folder.path() / "log", hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log");
    core::PipelinedExchangeCore* core = serving.load();
    ASSERT_NE(core, nullptr);
    const std::string socket = c.journal_dir + "/admin.sock";
    std::string error;

    {
        std::ofstream file{c.reference, std::ios::trunc};
        file << kReloadedReference;
    }
    const auto reloaded = client::ask_admin(
        socket, wire::AdminRequest{.action = wire::AdminAction::RELOAD_REFERENCE}, {}, 30s, error);
    ASSERT_TRUE(reloaded.has_value()) << error;
    EXPECT_EQ(reloaded->result, static_cast<std::int32_t>(wire::GatewayResult::FIELD))
        << "a change was refused: " << reloaded->text;
    EXPECT_NE(reloaded->text.find("added 241"), std::string::npos) << reloaded->text;
    EXPECT_NE(reloaded->text.find("halts changed 240"), std::string::npos) << reloaded->text;
    EXPECT_NE(reloaded->text.find("symbol 300: taker_fee changed"), std::string::npos)
        << reloaded->text;
    ASSERT_TRUE(primary.logged("reference_reloaded")) << text_of(folder.path() / "log");
    EXPECT_TRUE(primary.logged("reference_change_refused"));

    const auto funded =
        client::ask_admin(socket,
                          wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                             .uid = 100,
                                             .value = 1'000,
                                             .transaction = 77,
                                             .currency = 11},
                          {}, 10s, error);
    ASSERT_TRUE(funded.has_value()) << error;
    ASSERT_EQ(funded->result, 100) << funded->text;
    const auto order = [](std::int64_t id, std::int64_t uid, core::OrderAction action) {
        core::OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_type = core::OrderType::GTC;
        cmd.symbol = 241;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.action = action;
        cmd.price = 10;
        cmd.reserve_bid_price = action == core::OrderAction::BID ? 10 : 0;
        cmd.size = 1;
        return cmd;
    };
    core->submit_client(order(1, 100, core::OrderAction::ASK));
    ASSERT_TRUE(core->await(core->submit_client(order(2, 101, core::OrderAction::BID))));
    const auto buyer = core->single_user_report(101);
    ASSERT_TRUE(buyer.has_value());
    EXPECT_EQ(buyer->balances.at(11), 100) << "one lot of 241 bought";

    core->submit_client(order(3, 100, core::OrderAction::ASK));
    const auto delisted = client::ask_admin(
        socket, wire::AdminRequest{.action = wire::AdminAction::DELIST_SYMBOL, .symbol = 241}, {},
        10s, error);
    ASSERT_TRUE(delisted.has_value()) << error;
    EXPECT_EQ(delisted->result, 100) << delisted->text;
    ASSERT_TRUE(core->await(core->submit_client(order(4, 101, core::OrderAction::BID))));
    for (const std::int64_t uid : {100, 101}) {
        const auto report = core->single_user_report(uid);
        ASSERT_TRUE(report.has_value());
        EXPECT_FALSE(report->orders.contains(241)) << uid;
    }
    const auto resumed = client::ask_admin(
        socket, wire::AdminRequest{.action = wire::AdminAction::RESUME_SYMBOL, .symbol = 241}, {},
        10s, error);
    ASSERT_TRUE(resumed.has_value()) << error;
    EXPECT_NE(resumed->result, 100) << "DELISTED is never left";
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(PrimaryNode, BeginsARunWithItsReferenceDataAndComesBackFromItsSnapshots) {
    oeme::test::TempFolder folder{"node_primary"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.snapshot_interval_s = 1;
    c.snapshot_keep = 2;
    {
        std::atomic<bool> checked{false};
        NodeHooks hooks;
        hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
            EXPECT_EQ(epoch, 1U);
            const auto user = core.single_user_report(101);
            ASSERT_TRUE(user.has_value());
            EXPECT_EQ(user->balances.at(15), 1'000);
            EXPECT_NE(core.book(kSpot), nullptr);
            checked.store(true);
        };
        Running primary{c, reference(), folder.path() / "log1", hooks};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_TRUE(checked.load());
        EXPECT_TRUE(primary.node().ready());
        ASSERT_TRUE(primary.logged("snapshot", 5s));
        std::this_thread::sleep_for(1'200ms);
        EXPECT_EQ(primary.stop(), kExitStopped);
        const std::string log = text_of(folder.path() / "log1");
        for (const char* event :
             {"\"event\":\"run_begun\"", "\"event\":\"reference_applied\"", "\"why\":\"scheduled\"",
              "\"why\":\"at_stop\"", "\"event\":\"snapshot_dropped\"", "\"event\":\"stopped\""}) {
            EXPECT_NE(log.find(event), std::string::npos) << event << "\n" << log;
        }
    }
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    ASSERT_EQ(ids.size(), 2U);
    EXPECT_TRUE(store.journal_partitions(0).empty())
        << "the journal after the dropped snapshot 0 was kept";

    NodeHooks hooks;
    std::atomic<bool> checked{false};
    hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t) {
        const auto user = core.single_user_report(101);
        ASSERT_TRUE(user.has_value());
        EXPECT_EQ(user->balances.at(15), 1'000);
        checked.store(true);
    };
    Running again{c, reference(), folder.path() / "log2", hooks};
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_TRUE(checked.load());
    const std::string log = text_of(folder.path() / "log2");
    EXPECT_NE(
        log.find("\"event\":\"recovered\",\"snapshot\":" + std::to_string(std::ranges::max(ids))),
        std::string::npos)
        << log;
    EXPECT_EQ(log.find("reference_applied"), std::string::npos) << log;
    EXPECT_EQ(again.stop(), kExitStopped);
}

TEST(PrimaryNode, RefusesSnapshotsTakenUnderOtherRulesAndReferenceDataItCannotApply) {
    oeme::test::TempFolder folder{"node_refuses"};
    config::NodeConfig c = node_config(folder.path() / "data");
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving"));
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    config::NodeConfig other = c;
    other.core.matching.self_trade_prevention = core::SelfTradePrevention::CANCEL_BOTH;
    {
        Running primary{other, reference(), folder.path() / "log2"};
        EXPECT_EQ(primary.exit(), kExitCannotStart);
        EXPECT_NE(text_of(folder.path() / "log2").find("taken under other rules"),
                  std::string::npos);
    }
    EXPECT_NE(folder_state(other).error.find("other rules"), std::string::npos);
    config::NodeConfig spot_only = node_config(folder.path() / "fresh");
    spot_only.core.risk.margin_trading_enabled = false;
    spot_only.core.matching.margin_trading_enabled = false;
    Running primary{spot_only, reference(), folder.path() / "log3"};
    EXPECT_EQ(primary.exit(), kExitCannotStart);
    EXPECT_NE(text_of(folder.path() / "log3").find("needs core.margin_trading"), std::string::npos);
    core::FileSnapshotStorage store{run_folder(spot_only, 1), spot_only.name};
    EXPECT_TRUE(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0).empty());
}

std::string hex16(std::uint64_t value) {
    char text[17];
    std::snprintf(text, sizeof(text), "%016llx", static_cast<unsigned long long>(value));
    return text;
}

TEST(PrimaryNode, ArchivesEachFileBeforeItGoesAndARestoreFromTheArchiveIsWhereItStopped) {
    oeme::test::TempFolder folder{"node_archive"};
    const std::filesystem::path archive = folder.path() / "archive";
    config::NodeConfig c = node_config(folder.path() / "data");
    c.snapshot_interval_s = 1;
    c.snapshot_keep = 1;
    c.journal_archive_command =
        std::string{OEME_DEPLOY_DIR} + "/node/archive-copy.sh %p %f " + archive.string();
    c.journal_archive_poll_ms = 20;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        ASSERT_TRUE(primary.logged("snapshot_dropped", 10s)) << text_of(folder.path() / "log1");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    core::FileSnapshotStorage kept{run_folder(c, 1), c.name};
    core::FileSnapshotStorage archived{archive / "run-1", c.name};
    const std::vector<std::int64_t> kept_ids =
        kept.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    const std::vector<std::int64_t> archived_ids =
        archived.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    ASSERT_FALSE(kept_ids.empty());
    ASSERT_LE(kept_ids.size(), 2U);
    ASSERT_GE(archived_ids.size(), kept_ids.size() + 1);
    EXPECT_EQ(archived_ids.front(), 0);
    EXPECT_EQ(archived_ids.back(), kept_ids.back());
    EXPECT_FALSE(archived.journal_partitions(0).empty()) << "the dropped snapshot's journal";

    const std::filesystem::path restored = folder.path() / "restored";
    const std::string restore = "bash " + std::string{OEME_DEPLOY_DIR} + "/node/restore.sh "
                                + archive.string() + " " + restored.string() + " >/dev/null";
    ASSERT_EQ(std::system(restore.c_str()), 0);
    ASSERT_NE(std::system(restore.c_str()), 0) << "a restore into a node's folder";
    config::NodeConfig again = c;
    again.journal_dir = restored.string();
    again.journal_archive_command.clear();
    const FolderState was = folder_state(c);
    const FolderState is = folder_state(again);
    ASSERT_TRUE(was.error.empty()) << was.error;
    ASSERT_TRUE(is.error.empty()) << is.error;
    EXPECT_EQ(is.role, "PRIMARY");
    EXPECT_EQ(is.epoch, 1U);
    EXPECT_EQ(is.sequence, was.sequence);
    EXPECT_EQ(is.hash, was.hash);
}

TEST(PrimaryNode, KeepsWhatItCouldNotArchiveAndSaysSoOnce) {
    oeme::test::TempFolder folder{"node_archive_fails"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.snapshot_interval_s = 1;
    c.snapshot_keep = 1;
    c.journal_archive_command = "exit 7";
    c.journal_archive_poll_ms = 20;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving"));
        ASSERT_TRUE(primary.logged("archive_failed", 5s));
        std::this_thread::sleep_for(2'500ms);
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    const std::string log = text_of(folder.path() / "log1");
    EXPECT_EQ(log.find("snapshot_dropped"), std::string::npos) << log;
    EXPECT_NE(log.find("\"status\":7"), std::string::npos) << log;
    std::size_t lines = 0;
    for (std::size_t at = log.find("archive_failed"); at != std::string::npos;
         at = log.find("archive_failed", at + 1)) {
        ++lines;
    }
    EXPECT_EQ(lines, 1U) << log;
    core::FileSnapshotStorage kept{run_folder(c, 1), c.name};
    EXPECT_GE(kept.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0).size(), 3U);
}

TEST(PrimaryNode, ArchivesWhatIsLeftAsItStops) {
    oeme::test::TempFolder folder{"node_archive_stop"};
    const std::filesystem::path archive = folder.path() / "archive";
    config::NodeConfig c = node_config(folder.path() / "data");
    c.journal_archive_command =
        std::string{OEME_DEPLOY_DIR} + "/node/archive-copy.sh %p %f " + archive.string();
    c.journal_archive_poll_ms = 3'600'000;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving"));
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    core::FileSnapshotStorage kept{run_folder(c, 1), c.name};
    core::FileSnapshotStorage archived{archive / "run-1", c.name};
    const std::vector<std::int64_t> kept_ids =
        kept.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    ASSERT_FALSE(kept_ids.empty());
    EXPECT_EQ(archived.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0), kept_ids);
}

TEST(PrimaryNode, StartsUnderOtherRulesOnlyFromAStopSnapshotAndOnlyWhenTold) {
    oeme::test::TempFolder folder{"node_rules"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.admin = true;
    c.snapshot_keep = 0;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving"));
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    config::NodeConfig other = c;
    other.core.matching.self_trade_prevention = core::SelfTradePrevention::CANCEL_BOTH;
    const std::string old_rules = hex16(core::config_fingerprint(c.core));
    {
        Running primary{other, reference(), folder.path() / "log2"};
        EXPECT_EQ(primary.exit(), kExitCannotStart);
        EXPECT_NE(text_of(folder.path() / "log2").find("\"rules\":\"" + old_rules + "\""),
                  std::string::npos)
            << text_of(folder.path() / "log2");
    }
    other.accept_rules = hex16(core::config_fingerprint(other.core));
    {
        Running primary{other, reference(), folder.path() / "log3"};
        EXPECT_EQ(primary.exit(), kExitCannotStart);
    }
    other.accept_rules = old_rules;
    {
        Running primary{other, reference(), folder.path() / "log4"};
        ASSERT_TRUE(primary.logged("rules_changed")) << text_of(folder.path() / "log4");
        ASSERT_TRUE(primary.logged("serving"));
        std::string error;
        const auto snapshot = client::ask_admin(
            c.journal_dir + "/admin.sock",
            wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT}, {}, 10s, error);
        ASSERT_TRUE(snapshot.has_value()) << error;
        const auto added = client::ask_admin(
            c.journal_dir + "/admin.sock",
            wire::AdminRequest{.action = wire::AdminAction::ADD_ACCOUNT, .uid = 9'000}, {}, 10s,
            error);
        ASSERT_TRUE(added.has_value()) << error;
        EXPECT_EQ(added->result, 100);
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    ASSERT_GE(ids.size(), 2U);
    ASSERT_TRUE(store.drop_snapshot(ids.back()));
    config::NodeConfig back = c;
    back.accept_rules = hex16(core::config_fingerprint(other.core));
    Running primary{back, reference(), folder.path() / "log5"};
    EXPECT_EQ(primary.exit(), kExitCannotStart);
    EXPECT_NE(text_of(folder.path() / "log5").find("taken under other rules"), std::string::npos);
}

TEST(StandbyNode, FollowsItsPrimaryAndPromotedBeginsTheNextEpochsRun) {
    oeme::test::TempFolder folder{"node_standby"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog");
    ASSERT_TRUE(primary->logged("serving"));
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(standby.logged("primary_connected")) << text_of(folder.path() / "slog");
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog");
    EXPECT_TRUE(standby.node().ready());
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost"));

    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("serving")) << text_of(folder.path() / "slog");
    EXPECT_EQ(standby.node().epoch(), 2U);
    EXPECT_EQ(standby.node().role(), "PRIMARY");
    EXPECT_EQ(standby.stop(), kExitStopped);

    const std::optional<NodeState> state = read_node_state(folder.path() / "s" / "node.state");
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(state->role, "PRIMARY");
    EXPECT_EQ(state->epoch, 2U);
    const FolderState promoted = folder_state(s);
    EXPECT_TRUE(promoted.error.empty()) << promoted.error;
    EXPECT_EQ(promoted.role, "PRIMARY");
    EXPECT_EQ(promoted.epoch, 2U);
    const std::string log = text_of(folder.path() / "slog");
    EXPECT_NE(log.find("\"event\":\"promoted\",\"epoch\":2"), std::string::npos) << log;

    NodeHooks hooks;
    std::atomic<bool> checked{false};
    hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        EXPECT_EQ(epoch, 3U);
        const auto user = core.single_user_report(103);
        ASSERT_TRUE(user.has_value());
        EXPECT_EQ(user->balances.at(15), 1'000);
        checked.store(true);
    };
    config::NodeConfig alone = s;
    alone.replication_restart_wait_s = 0;
    alone.replication_restart_alone = true;
    Running again{alone, {}, folder.path() / "slog2", hooks};
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "slog2");
    EXPECT_TRUE(checked.load());
    EXPECT_EQ(again.node().role(), "PRIMARY");
    EXPECT_NE(text_of(folder.path() / "slog2").find("\"event\":\"state_file\""), std::string::npos);
    EXPECT_EQ(again.stop(), kExitStopped);
}

std::string one_session_file(const std::filesystem::path& folder) {
    const auto file = folder / "sessions";
    {
        std::ofstream out{file};
        out << "1 100 " << std::string(64, '0').replace(1, 1, "1") << " 0 0 no\n";
    }
    std::filesystem::permissions(file, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write);
    return file.string();
}

wire::Key one_session_key() {
    wire::Key key{};
    key[0] = 0x01;
    return key;
}

std::int64_t wall_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

TEST(StandbyNode, PromotedItExpiresOrdersAndAClientAsksItForWhatTheOldPrimarySent) {
    oeme::test::TempFolder folder{"node_failover_client"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    p.tick_ms = 20;
    p.gateway_address = "127.0.0.1";
    p.gateway_port = free_port();
    p.gateway_sessions = one_session_file(folder.path());
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.gateway_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog");
    ASSERT_TRUE(primary->logged("gateway_listening")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog");

    const auto session = [](std::uint16_t port) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", port, error);
        EXPECT_NE(connection, nullptr) << error;
        return std::make_unique<client::Session>(std::move(connection), 1, one_session_key());
    };
    const std::int64_t expires = wall_ns() + 2'000'000'000;
    std::int64_t placed_at = 0;
    std::int64_t placed_seq = 0;
    std::int8_t placed_shard = -1;
    {
        auto c = session(primary->node().gateway_port());
        ASSERT_TRUE(c->login(5s).accepted);
        c->place(wire::NewOrder{.cl_ord_id = 1,
                                .symbol = kSpot,
                                .side = wire::kBid,
                                .type = wire::kGtc,
                                .price = 5,
                                .size = 1,
                                .reserve_price = 5,
                                .expire_time = expires});
        const auto frame = c->next(5s);
        ASSERT_TRUE(frame.has_value());
        const auto ack = wire::as<wire::Ack>(*frame);
        ASSERT_TRUE(ack.has_value());
        ASSERT_EQ(ack->result, 100) << wire::result_name(ack->result);
        placed_at = ack->time;
        placed_seq = ack->shard_seq;
        placed_shard = ack->shard;
    }
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_LT(wall_ns(), expires) << "the primary stopped too late to tell its standby's clock";
    ASSERT_TRUE(standby.logged("primary_lost"));
    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("gateway_listening")) << text_of(folder.path() / "slog");

    auto c = session(standby.node().gateway_port());
    const client::LoginOutcome outcome = c->login(5s);
    ASSERT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
    std::optional<wire::OrderDone> expired;
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!expired && std::chrono::steady_clock::now() < deadline) {
        if (const auto frame = c->next(500ms)) {
            expired = wire::as<wire::OrderDone>(*frame);
        }
    }
    ASSERT_TRUE(expired.has_value());
    EXPECT_EQ(expired->why, wire::Why::EXPIRED);
    EXPECT_EQ(expired->order_id, c->order_id(1));
    EXPECT_GE(expired->time, expires);
    EXPECT_EQ(expired->account, 100);

    ASSERT_TRUE(c->history_request(1, 0));
    std::vector<std::uint16_t> types;
    std::optional<wire::RequestDone> done;
    while (!done) {
        const auto frame = c->next(5s);
        ASSERT_TRUE(frame.has_value());
        const auto type = wire::header_of(frame->data()).type;
        if (type == static_cast<std::uint16_t>(wire::Type::HEARTBEAT)) {
            continue;
        }
        if ((done = wire::as<wire::RequestDone>(*frame))) {
            break;
        }
        types.push_back(type);
        if (const auto ack = wire::as<wire::Ack>(*frame)) {
            EXPECT_EQ(ack->time, placed_at);
            EXPECT_EQ(ack->result, 100);
            EXPECT_EQ(ack->shard, placed_shard) << "the standby numbers as its primary did";
            EXPECT_EQ(ack->shard_seq, placed_seq);
        }
    }
    EXPECT_EQ(types,
              (std::vector<std::uint16_t>{static_cast<std::uint16_t>(wire::Type::FUNDS_MOVEMENT),
                                          static_cast<std::uint16_t>(wire::Type::ACK),
                                          static_cast<std::uint16_t>(wire::Type::ORDER_DONE)}));
    EXPECT_EQ(done->count, 3U);
    EXPECT_EQ(done->time, expired->time);
    EXPECT_EQ(standby.stop(), kExitStopped);
}

TEST(StandbyNode, PromotedItSendsAgainTheLastAnswersTheOldPrimarySent) {
    oeme::test::TempFolder folder{"node_failover_last"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    p.tick_ms = 0;
    p.gateway_address = "127.0.0.1";
    p.gateway_port = free_port();
    p.gateway_sessions = one_session_file(folder.path());
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.gateway_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog");
    ASSERT_TRUE(primary->logged("gateway_listening")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog");

    const auto session = [](std::uint16_t port) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", port, error);
        EXPECT_NE(connection, nullptr) << error;
        return std::make_unique<client::Session>(std::move(connection), 1, one_session_key());
    };
    std::uint64_t last_sent = 0;
    {
        auto c = session(primary->node().gateway_port());
        ASSERT_TRUE(c->login(5s).accepted);
        c->place(wire::NewOrder{.cl_ord_id = 1,
                                .symbol = kSpot,
                                .side = wire::kBid,
                                .type = wire::kGtc,
                                .price = 5,
                                .size = 1,
                                .reserve_price = 5});
        std::optional<wire::Ack> ack;
        while (!ack) {
            const auto frame = c->next(5s);
            ASSERT_TRUE(frame.has_value());
            ack = wire::as<wire::Ack>(*frame);
        }
        ASSERT_EQ(ack->result, 100) << wire::result_name(ack->result);
        last_sent = c->next_client_seq() - 1;
    }
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost"));
    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("gateway_listening")) << text_of(folder.path() / "slog");

    auto c = session(standby.node().gateway_port());
    c->set_client_seq(last_sent);
    ASSERT_TRUE(c->login(5s).accepted);
    ASSERT_TRUE(c->history_request(1, 0));
    bool acked = false;
    while (true) {
        const auto frame = c->next(5s);
        ASSERT_TRUE(frame.has_value()) << "no REQUEST_DONE for the history";
        if (const auto done = wire::as<wire::RequestDone>(*frame); done && done->request == 1) {
            break;
        }
        if (const auto ack = wire::as<wire::Ack>(*frame)) {
            acked = acked || ack->order_id == c->order_id(1);
        }
    }
    EXPECT_TRUE(acked) << "the last group the standby replayed never reached its history";
    EXPECT_EQ(standby.stop(), kExitStopped);
}

TEST(NodeFolder, APrimaryAndItsStandbyStoppedHoldTheSameStateAndSaySo) {
    oeme::test::TempFolder folder{"node_folder"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

    EXPECT_NE(folder_state(p).error.find("no run folder"), std::string::npos);

    std::atomic<bool> traded{false};
    NodeHooks hooks;
    hooks.serving = [&traded](core::PipelinedExchangeCore& core, std::uint64_t) {
        std::int64_t last = -1;
        for (std::int64_t i = 0; i < 4; ++i) {
            core::OrderCommand bid;
            bid.command = OrderCommandType::PLACE_ORDER;
            bid.action = core::OrderAction::BID;
            bid.symbol = kSpot;
            bid.uid = 100 + i;
            bid.order_id = 1 + i;
            bid.price = 10 + i;
            bid.reserve_bid_price = bid.price;
            bid.size = 1 + i;
            last = core.submit_client(bid);
        }
        core::OrderCommand cancel;
        cancel.command = OrderCommandType::CANCEL_ORDER;
        cancel.symbol = kSpot;
        cancel.uid = 101;
        cancel.order_id = 2;
        last = core.submit_client(cancel);
        EXPECT_TRUE(core.await(last));
        traded.store(true);
    };
    auto primary_node = std::make_unique<Running>(p, reference(), folder.path() / "plog", hooks);
    ASSERT_TRUE(primary_node->logged("serving")) << text_of(folder.path() / "plog");
    ASSERT_TRUE(traded.load());
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(standby.logged("primary_connected")) << text_of(folder.path() / "slog");
    ASSERT_TRUE(primary_node->logged("standby_whole")) << text_of(folder.path() / "plog");
    EXPECT_EQ(primary_node->stop(), kExitStopped);
    primary_node.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(folder.path() / "slog");
    EXPECT_EQ(standby.stop(), kExitStopped);

    const FolderState primary = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(primary.error.empty()) << primary.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(primary.role, "PRIMARY");
    EXPECT_EQ(copy.role, "STANDBY");
    EXPECT_EQ(primary.epoch, 1U);
    EXPECT_EQ(copy.epoch, 1U);
    EXPECT_NE(primary.hash, 0U);
    EXPECT_EQ(copy.hash, primary.hash);
    EXPECT_GE(copy.sequence, 5);
    EXPECT_EQ(primary.sequence, copy.sequence);
    EXPECT_EQ(folder_state(p).hash, primary.hash);
    EXPECT_EQ(folder_state(s).hash, copy.hash);

    config::NodeConfig quiet = node_config(folder.path() / "q");
    {
        Running alone{quiet, reference(), folder.path() / "qlog"};
        ASSERT_TRUE(alone.logged("serving"));
        EXPECT_EQ(alone.stop(), kExitStopped);
    }
    const FolderState none = folder_state(quiet);
    ASSERT_TRUE(none.error.empty()) << none.error;
    EXPECT_NE(none.hash, primary.hash);

    config::NodeConfig witness = p;
    witness.role = "WITNESS";
    EXPECT_FALSE(folder_state(witness).error.empty());
}

std::int64_t bid_and_cancel(core::PipelinedExchangeCore& core, std::int64_t first) {
    std::int64_t last = -1;
    for (std::int64_t i = 0; i < 4; ++i) {
        core::OrderCommand bid;
        bid.command = OrderCommandType::PLACE_ORDER;
        bid.action = core::OrderAction::BID;
        bid.symbol = kSpot;
        bid.uid = 100 + i;
        bid.order_id = first + i;
        bid.price = 10 + i;
        bid.reserve_bid_price = bid.price;
        bid.size = 1;
        last = core.submit_client(bid);
    }
    core::OrderCommand cancel;
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.symbol = kSpot;
    cancel.uid = 101;
    cancel.order_id = first + 1;
    last = core.submit_client(cancel);
    EXPECT_TRUE(core.await(last));
    return last;
}

struct Pair {
    config::NodeConfig p;
    config::NodeConfig s;
};
Pair replicated_pair(const std::filesystem::path& folder) {
    Pair pair;
    pair.p = node_config(folder / "p");
    pair.p.pipeline.replication = true;
    pair.p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    pair.p.pipeline.replica_loss_timeout = 200ms;
    pair.p.replication_port = free_port();
    pair.s = pair.p;
    pair.s.role = "STANDBY";
    pair.s.node_id = 2;
    pair.s.journal_dir = (folder / "s").string();
    pair.s.replication_port = free_port();
    pair.s.standby_of = "127.0.0.1:" + std::to_string(pair.p.replication_port);
    pair.p.standby_of = "127.0.0.1:" + std::to_string(pair.s.replication_port);
    return pair;
}

TEST(NodeFolder, APrimaryStartedAgainMeetsItsStandbyAndBothBeginTheNextRunWithoutACopy) {
    oeme::test::TempFolder folder{"node_restart"};
    auto [p, s] = replicated_pair(folder.path());
    NodeHooks first;
    first.serving = [](core::PipelinedExchangeCore& core, std::uint64_t) {
        bid_and_cancel(core, 1);
    };
    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog1", first);
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog1");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog1");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(folder.path() / "slog");

    NodeHooks second;
    second.serving = [](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        EXPECT_EQ(epoch, 2U);
        bid_and_cancel(core, 11);
    };
    primary =
        std::make_unique<Running>(p, config::ReferenceData{}, folder.path() / "plog2", second);
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog2") << "\n"
                                            << text_of(folder.path() / "slog");
    const std::string said = text_of(folder.path() / "plog2");
    EXPECT_NE(said.find("\"event\":\"standby_met\""), std::string::npos) << said;
    EXPECT_NE(said.find("\"event\":\"run_begun\",\"epoch\":2,\"from\":1"), std::string::npos)
        << said;
    ASSERT_TRUE(standby.logged("next_run")) << text_of(folder.path() / "slog");
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog2") << "\n"
                                                  << text_of(folder.path() / "slog");
    const std::string followed = text_of(folder.path() / "slog");
    EXPECT_EQ(followed.find("\"event\":\"seeded\""), followed.rfind("\"event\":\"seeded\""))
        << followed;
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost"));
    EXPECT_EQ(standby.stop(), kExitStopped);

    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(mine.epoch, 2U);
    EXPECT_EQ(copy.epoch, 2U);
    EXPECT_EQ(copy.hash, mine.hash);
}

void place_and_cancel(core::PipelinedExchangeCore& core, std::int64_t first, std::int64_t pairs) {
    std::int64_t last = -1;
    for (std::int64_t i = 0; i < pairs; ++i) {
        core::OrderCommand bid;
        bid.command = OrderCommandType::PLACE_ORDER;
        bid.action = core::OrderAction::BID;
        bid.symbol = kSpot;
        bid.uid = 100;
        bid.order_id = first + i;
        bid.price = 10;
        bid.reserve_bid_price = bid.price;
        bid.size = 1;
        static_cast<void>(core.submit_client(bid));
        core::OrderCommand cancel;
        cancel.command = OrderCommandType::CANCEL_ORDER;
        cancel.symbol = kSpot;
        cancel.uid = 100;
        cancel.order_id = first + i;
        last = core.submit_client(cancel);
    }
    EXPECT_TRUE(core.await(last));
}

TEST(NodeFolder, APrimaryStartedAgainCatchesUpAStandbyThatFellBehindAndGivesUpASilentPrimary) {
    oeme::test::TempFolder folder{"node_catch_up"};
    auto [p, s] = replicated_pair(folder.path());
    s.standby_silence_ms = 40;
    constexpr std::int64_t kPairs = 200'000;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks first;
    first.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            place_and_cancel(core, 1, kPairs);
            serving.store(&core);
        }
    };
    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog1", first);
    ASSERT_TRUE(primary->logged("serving", 120s)) << text_of(folder.path() / "plog1");
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, folder.path() / "slog1");
    ASSERT_TRUE(primary->logged("standby_whole", 120s)) << text_of(folder.path() / "plog1");
    ASSERT_NE(serving.load(), nullptr);
    EXPECT_EQ(standby->stop(), kExitStopped);
    standby.reset();
    bid_and_cancel(*serving.load(), 10 * kPairs);
    ASSERT_TRUE(primary->logged("answering_alone")) << text_of(folder.path() / "plog1");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();

    standby = std::make_unique<Running>(s, config::ReferenceData{}, folder.path() / "slog2");
    ASSERT_TRUE(standby->logged("following", 120s)) << text_of(folder.path() / "slog2");
    primary = std::make_unique<Running>(p, config::ReferenceData{}, folder.path() / "plog2");
    ASSERT_TRUE(primary->logged("serving", 120s)) << text_of(folder.path() / "plog2") << "\n"
                                                  << text_of(folder.path() / "slog2");
    const std::string said = text_of(folder.path() / "plog2");
    EXPECT_NE(said.find("\"event\":\"standby_caught_up\""), std::string::npos)
        << said << "\n"
        << text_of(folder.path() / "slog2");
    ASSERT_TRUE(standby->logged("next_run", 30s)) << text_of(folder.path() / "slog2");
    ASSERT_TRUE(primary->logged("standby_whole", 30s)) << text_of(folder.path() / "plog2");
    EXPECT_EQ(text_of(folder.path() / "slog2").find("\"event\":\"seeding\""), std::string::npos)
        << text_of(folder.path() / "slog2");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby->logged("primary_lost"));
    EXPECT_EQ(standby->stop(), kExitStopped);
    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(mine.epoch, 2U);
    EXPECT_EQ(copy.epoch, 2U);
    EXPECT_EQ(copy.hash, mine.hash);
}

void copy_folder(const std::filesystem::path& from, const std::filesystem::path& to) {
    namespace fs = std::filesystem;
    fs::create_directories(to);
    for (auto it = fs::recursive_directory_iterator{from}; it != fs::recursive_directory_iterator{};
         ++it) {
        const fs::path target = to / fs::relative(it->path(), from);
        if (it->is_directory()) {
            fs::create_directories(target);
        } else if (it->is_regular_file()) {
            fs::create_directories(target.parent_path());
            fs::copy_file(it->path(), target, fs::copy_options::overwrite_existing);
        }
    }
}

TEST(NodeFolder, APrimaryStartedAgainWithLessThanItsStandbyFetchesTheRestFromIt) {
    oeme::test::TempFolder folder{"node_fetch"};
    auto [p, s] = replicated_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks first;
    first.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            bid_and_cancel(core, 1);
            serving.store(&core);
        }
    };
    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog1", first);
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog1");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog1");
    ASSERT_NE(serving.load(), nullptr);
    const std::filesystem::path kept = folder.path() / "p-kept";
    copy_folder(p.journal_dir, kept);
    bid_and_cancel(*serving.load(), 21);
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(folder.path() / "slog");
    std::filesystem::remove_all(p.journal_dir);
    copy_folder(kept, p.journal_dir);

    primary = std::make_unique<Running>(p, config::ReferenceData{}, folder.path() / "plog2");
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog2") << "\n"
                                            << text_of(folder.path() / "slog");
    const std::string said = text_of(folder.path() / "plog2");
    EXPECT_NE(said.find("\"event\":\"fetched\""), std::string::npos) << said;
    ASSERT_TRUE(standby.logged("next_run")) << text_of(folder.path() / "slog");
    const std::string followed = text_of(folder.path() / "slog");
    EXPECT_EQ(followed.find("\"event\":\"seeded\""), followed.rfind("\"event\":\"seeded\""))
        << followed;
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost"));
    EXPECT_EQ(standby.stop(), kExitStopped);
    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(mine.epoch, 2U);
    EXPECT_EQ(copy.hash, mine.hash);
}

TEST(NodeFolder, APrimaryStartedAgainWithNoStandbyWaitsUnlessToldToGoOnAlone) {
    oeme::test::TempFolder folder{"node_restart_alone"};
    auto [p, s] = replicated_pair(folder.path());
    {
        Running primary{p, reference(), folder.path() / "plog1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog1");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    p.replication_restart_wait_s = 0;
    {
        Running primary{p, config::ReferenceData{}, folder.path() / "plog2"};
        ASSERT_TRUE(primary.logged("waiting_for_standby")) << text_of(folder.path() / "plog2");
        EXPECT_FALSE(primary.logged("serving", 500ms)) << text_of(folder.path() / "plog2");
        EXPECT_EQ(primary.stop(), kExitStopped) << text_of(folder.path() / "plog2");
        const std::string said = text_of(folder.path() / "plog2");
        EXPECT_NE(said.find("\"event\":\"stopped\",\"held\":-1"), std::string::npos) << said;
        EXPECT_EQ(said.find("\"event\":\"serving\""), std::string::npos) << said;
        EXPECT_EQ(said.find("\"event\":\"run_begun\""), std::string::npos) << said;
    }
    p.replication_restart_alone = true;
    Running primary{p, config::ReferenceData{}, folder.path() / "plog3"};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog3");
    EXPECT_TRUE(primary.logged("restarting_alone", 0ms));
    EXPECT_EQ(primary.node().epoch(), 2U);
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(NodeFolder, AStandbyWithNothingIsSeededOverTheLinkFromThePrimarysNewestSnapshot) {
    oeme::test::TempFolder folder{"node_seed"};
    auto [p, s] = replicated_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        bid_and_cancel(core, 1);
        serving.store(&core);
    };
    Running primary{p, reference(), folder.path() / "plog", hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    std::string error;
    const std::optional<client::AdminAnswer> taken = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT},
        {}, 10s, error);
    ASSERT_TRUE(taken.has_value()) << error;
    ASSERT_EQ(taken->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
        << taken->text;
    ASSERT_NE(serving.load(), nullptr);
    bid_and_cancel(*serving.load(), 21);

    s.name = "elsewhere";
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(standby.logged("seeded")) << text_of(folder.path() / "slog") << "\n"
                                          << text_of(folder.path() / "plog");
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(folder.path() / "plog") << "\n"
                                                 << text_of(folder.path() / "slog");
    const std::string said = text_of(folder.path() / "slog");
    EXPECT_NE(said.find("\"event\":\"seeded\",\"epoch\":1,\"snapshot\":1"), std::string::npos)
        << said;
    EXPECT_EQ(primary.stop(), kExitStopped);
    ASSERT_TRUE(standby.logged("primary_lost"));
    EXPECT_EQ(standby.stop(), kExitStopped);
    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(copy.hash, mine.hash);
}

TEST(StandbyNode, ASwitchoverHandsTheRoleOverAndTheOldPrimaryFollowsIntoTheNewRun) {
    oeme::test::TempFolder folder{"node_switchover"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 60'000;
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    auto [p, s] = replicated_pair(folder.path());
    p.witness_address = "127.0.0.1:" + std::to_string(w.witness_port);
    s.witness_address = p.witness_address;
    s.standby_silence_ms = 60'000;
    NodeHooks hooks;
    hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            bid_and_cancel(core, 1);
        }
    };
    Running primary{p, reference(), folder.path() / "plog", hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(folder.path() / "plog");

    std::string error;
    const std::optional<client::AdminAnswer> asked = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SWITCHOVER},
        {}, 10s, error);
    ASSERT_TRUE(asked.has_value()) << error;
    ASSERT_EQ(asked->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
        << asked->text;
    ASSERT_TRUE(standby.logged("promoted")) << text_of(folder.path() / "slog") << "\n"
                                            << text_of(folder.path() / "plog");
    ASSERT_TRUE(standby.logged("serving")) << text_of(folder.path() / "slog");
    EXPECT_EQ(standby.node().epoch(), 2U);
    EXPECT_EQ(standby.node().role(), "PRIMARY");
    ASSERT_TRUE(primary.logged("next_run")) << text_of(folder.path() / "plog");
    ASSERT_TRUE(standby.logged("standby_whole")) << text_of(folder.path() / "slog") << "\n"
                                                 << text_of(folder.path() / "plog");
    EXPECT_EQ(primary.node().role(), "STANDBY");
    EXPECT_EQ(primary.node().epoch(), 2U);
    const std::string said = text_of(folder.path() / "slog");
    EXPECT_EQ(said.find("old_primary_told"), std::string::npos) << said;
    EXPECT_TRUE(witness.logged("released", 0ms));
    EXPECT_NE(said.find("\"event\":\"granted\",\"epoch\":2"), std::string::npos) << said;

    EXPECT_EQ(standby.stop(), kExitStopped);
    ASSERT_TRUE(primary.logged("primary_lost"));
    EXPECT_EQ(primary.stop(), kExitStopped);
    EXPECT_EQ(witness.stop(), kExitStopped);
    const std::optional<NodeState> old = read_node_state(folder.path() / "p" / "node.state");
    ASSERT_TRUE(old.has_value());
    EXPECT_EQ(old->role, "STANDBY");
    EXPECT_EQ(old->epoch, 2U);
    const FolderState mine = folder_state(s);
    const FolderState copy = folder_state(p);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(copy.hash, mine.hash);
}

TEST(NodeFolder, AStandbyItsPrimaryRefusesAsksAgainSlowlyAndThePrimarySaysSo) {
    oeme::test::TempFolder folder{"node_refused"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);
    s.core.risk.risk_processing_enabled = !p.core.risk.risk_processing_enabled;
    s.core.matching.risk_processing_enabled = s.core.risk.risk_processing_enabled;

    Running primary{p, reference(), folder.path() / "plog"};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary.logged("standby_refused")) << text_of(folder.path() / "plog");
    std::this_thread::sleep_for(2s);
    const std::string said = text_of(folder.path() / "slog");
    std::size_t tries = 0;
    for (const char* asked : {"primary_connected", "seed_refused", "seed_failed"}) {
        for (std::size_t at = said.find(asked); at != std::string::npos;
             at = said.find(asked, at + 1)) {
            ++tries;
        }
    }
    // Retry waits double from 20 ms up to a second: about eight tries in two seconds.
    EXPECT_GE(tries, 2U) << said;
    EXPECT_LE(tries, 15U) << said;
    EXPECT_FALSE(primary.logged("standby_whole", 0ms));
    EXPECT_EQ(standby.stop(), kExitStopped);
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(WitnessNode, GrantsTheNextEpochOnlyOnceTheHoldersLeaseHasRunOutAndKeepsItAcrossARestart) {
    oeme::test::TempFolder folder{"node_witness"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 200;
    const std::string where = "127.0.0.1:" + std::to_string(w.witness_port);
    {
        Running witness{w, {}, folder.path() / "wlog"};
        ASSERT_TRUE(witness.logged("witness_ready"));
        WitnessClient holder{where};
        WitnessClient claimant{where};
        const auto renewed = holder.ask(Ask::RENEW, 1, 1, 0, 1s);
        ASSERT_TRUE(renewed.has_value());
        EXPECT_EQ(renewed->kind, 1U);
        const auto early = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
        ASSERT_TRUE(early.has_value());
        EXPECT_EQ(early->kind, 0U) << "granted while the holder's lease ran";
        std::this_thread::sleep_for(300ms);
        const auto granted = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
        ASSERT_TRUE(granted.has_value());
        EXPECT_EQ(granted->kind, 1U);
        EXPECT_EQ(granted->epoch, 2U);
        EXPECT_EQ(granted->node, 2U);
        const auto old = holder.ask(Ask::RENEW, 1, 1, 0, 1s);
        ASSERT_TRUE(old.has_value());
        EXPECT_EQ(old->kind, 0U);
        EXPECT_EQ(old->epoch, 2U);
        EXPECT_EQ(witness.stop(), kExitStopped);
    }
    const std::optional<WitnessState> kept =
        load_witness((folder.path() / "w" / "witness.state").string());
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->epoch, 2U);
    EXPECT_EQ(kept->holder, 2U);
    Running witness{w, {}, folder.path() / "wlog2"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    EXPECT_NE(text_of(folder.path() / "wlog2").find("\"epoch\":2,\"holder\":2"), std::string::npos);
}

TEST(WitnessNode, AQueryChangesNothingAndAReleaseLetsAClaimInAtOnceButNoRenewal) {
    oeme::test::TempFolder folder{"node_witness_release"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 60'000;
    const std::string where = "127.0.0.1:" + std::to_string(w.witness_port);
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    WitnessClient holder{where};
    WitnessClient claimant{where};
    ASSERT_EQ(holder.ask(Ask::RENEW, 1, 1, 1, 1s).value_or(WitnessMessage{}).kind, 1U)
        << "renewed, answering alone";
    const auto asked = claimant.ask(Ask::QUERY, 2, 0, 0, 1s);
    ASSERT_TRUE(asked.has_value());
    EXPECT_EQ(asked->epoch, 1U);
    EXPECT_EQ(asked->node, 1U);
    EXPECT_EQ(asked->applied, 0) << "the holder answers alone: its standby is not whole";
    EXPECT_EQ(claimant.ask(Ask::CLAIM, 2, 1, 10, 1s).value_or(WitnessMessage{}).kind, 0U);
    EXPECT_EQ(claimant.ask(Ask::RELEASE, 2, 1, 0, 1s).value_or(WitnessMessage{}).kind, 0U)
        << "only the holder gives the role up";

    ASSERT_EQ(holder.ask(Ask::RELEASE, 1, 1, 0, 1s).value_or(WitnessMessage{}).kind, 1U);
    ASSERT_TRUE(witness.logged("released"));
    EXPECT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{.kind = 1}).kind, 0U)
        << "a renewal after the release";
    const auto granted = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U) << "the released role, at once and whole again";
    EXPECT_EQ(granted->epoch, 2U);
    EXPECT_EQ(granted->node, 2U);
}

TEST(WitnessNode, AReleaseSaysWhetherTheStandbyIsWholeAndOneNotWholeLetsNoClaimIn) {
    oeme::test::TempFolder folder{"node_witness_release_whole"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 60'000;
    const std::string where = "127.0.0.1:" + std::to_string(w.witness_port);
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    WitnessClient holder{where};
    WitnessClient claimant{where};
    ASSERT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{}).kind, 1U)
        << "renewed, its standby whole";

    ASSERT_EQ(holder.ask(Ask::RELEASE, 1, 1, 1, 1s).value_or(WitnessMessage{}).kind, 1U);
    ASSERT_TRUE(witness.logged("released"));
    EXPECT_NE(text_of(folder.path() / "wlog").find("\"standby_whole\":0"), std::string::npos)
        << text_of(folder.path() / "wlog");
    EXPECT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{.kind = 1}).kind, 0U)
        << "a renewal after the release";
    const auto asked = claimant.ask(Ask::QUERY, 2, 0, 0, 1s);
    ASSERT_TRUE(asked.has_value());
    EXPECT_EQ(asked->applied, 0) << "released not whole, the witness says whole";
    const auto refused = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->kind, 0U) << "a standby that is not whole was granted the released role";
    EXPECT_EQ(refused->epoch, 1U);

    const auto back = holder.ask(Ask::ADVANCE, 1, 1, 0, 1s);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->kind, 1U) << "the holder could not take back a role released not whole";
    EXPECT_EQ(back->epoch, 2U);
    ASSERT_EQ(holder.ask(Ask::RELEASE, 1, 2, 0, 1s).value_or(WitnessMessage{}).kind, 1U);
    const auto granted = claimant.ask(Ask::CLAIM, 2, 2, 10, 1s);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U) << "released whole, the claim waited";
    EXPECT_EQ(granted->epoch, 3U);
    EXPECT_EQ(granted->node, 2U);
    EXPECT_NE(text_of(folder.path() / "wlog").find("\"standby_whole\":1"), std::string::npos)
        << text_of(folder.path() / "wlog");
    EXPECT_EQ(witness.stop(), kExitStopped);
}

WitnessMessage witness_say(std::uint32_t kind,
                           std::uint32_t node,
                           std::uint64_t epoch,
                           std::int64_t applied = 1) {
    return WitnessMessage{.magic = kWitnessSay,
                          .kind = kind,
                          .node = node,
                          .lease_ms = 300,
                          .epoch = epoch,
                          .applied = applied};
}

TEST(WitnessQuorum, AGrantNeedsAMajorityOfOneEpochAndANewerEpochAMajorityToo) {
    const std::array one{witness_say(1, 1, 3)};
    EXPECT_EQ(combine_witnesses(Ask::RENEW, 1, one, 1).value_or(WitnessMessage{}).kind, 1U);
    EXPECT_FALSE(combine_witnesses(Ask::RENEW, 1, {}, 1).has_value());

    const std::array two_alike{witness_say(1, 2, 4), witness_say(1, 2, 4)};
    const auto granted = combine_witnesses(Ask::CLAIM, 2, two_alike, 3);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U);
    EXPECT_EQ(granted->epoch, 4U);
    const std::array split{witness_say(1, 2, 4), witness_say(0, 1, 3), witness_say(1, 2, 5)};
    const auto refused = combine_witnesses(Ask::CLAIM, 2, split, 3);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->kind, 0U);
    EXPECT_EQ(refused->epoch, 4U) << "the newest epoch two of the three hold at least";
    EXPECT_FALSE(combine_witnesses(Ask::RENEW, 1, std::array{witness_say(1, 1, 3)}, 3).has_value())
        << "one answer of three is no majority";

    const std::array minority{witness_say(1, 1, 3), witness_say(1, 1, 3), witness_say(0, 2, 4)};
    const auto renewed = combine_witnesses(Ask::RENEW, 1, minority, 3);
    ASSERT_TRUE(renewed.has_value());
    EXPECT_EQ(renewed->kind, 1U);
    EXPECT_EQ(renewed->epoch, 3U);
    const std::array majority{witness_say(0, 2, 4), witness_say(1, 1, 3), witness_say(0, 2, 4)};
    const auto fenced = combine_witnesses(Ask::RENEW, 1, majority, 3);
    ASSERT_TRUE(fenced.has_value());
    EXPECT_EQ(fenced->kind, 0U);
    EXPECT_EQ(fenced->epoch, 4U);
    EXPECT_EQ(fenced->node, 2U);

    const std::array asked{witness_say(1, 1, 3, 1), witness_say(1, 1, 3, 0), witness_say(1, 2, 2)};
    const auto said = combine_witnesses(Ask::QUERY, 3, asked, 3);
    ASSERT_TRUE(said.has_value());
    EXPECT_EQ(said->epoch, 3U);
    EXPECT_EQ(said->node, 1U);
    EXPECT_EQ(said->applied, 0);
}

TEST(WitnessNode, ThreeWitnessesGrantByMajorityAndOneThatMissedAnAdvanceCatchesUp) {
    oeme::test::TempFolder folder{"node_witness_quorum"};
    std::vector<config::NodeConfig> configs;
    std::string where;
    for (int i = 0; i < 3; ++i) {
        config::NodeConfig w;
        w.role = "WITNESS";
        w.journal_dir = (folder.path() / ("w" + std::to_string(i))).string();
        w.witness_port = free_port();
        w.witness_lease_ms = 100;
        where += (i == 0 ? "" : ",") + std::string{"127.0.0.1:"} + std::to_string(w.witness_port);
        configs.push_back(w);
    }
    auto first =
        std::make_unique<Running>(configs[0], config::ReferenceData{}, folder.path() / "l0");
    Running second{configs[1], {}, folder.path() / "l1"};
    auto third =
        std::make_unique<Running>(configs[2], config::ReferenceData{}, folder.path() / "l2");
    ASSERT_TRUE(first->logged("witness_ready"));
    ASSERT_TRUE(second.logged("witness_ready"));
    ASSERT_TRUE(third->logged("witness_ready"));
    WitnessClient holder{where};
    EXPECT_EQ(holder.witnesses(), 3U);
    EXPECT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{}).kind, 1U);

    EXPECT_EQ(third->stop(), kExitStopped);
    third.reset();
    EXPECT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{}).kind, 1U);
    const auto advanced = holder.ask(Ask::ADVANCE, 1, 1, 0, 1s);
    ASSERT_TRUE(advanced.has_value());
    EXPECT_EQ(advanced->kind, 1U);
    EXPECT_EQ(advanced->epoch, 2U);

    EXPECT_EQ(first->stop(), kExitStopped);
    first.reset();
    EXPECT_FALSE(holder.ask(Ask::RENEW, 1, 2, 0, 300ms).has_value());

    third = std::make_unique<Running>(configs[2], config::ReferenceData{}, folder.path() / "l2b");
    ASSERT_TRUE(third->logged("witness_ready"));
    std::optional<WitnessMessage> again;
    for (int tries = 0; tries < 30 && !(again.has_value() && again->kind == 1); ++tries) {
        again = holder.ask(Ask::ADVANCE, 1, 1, 0, 1s);
        std::this_thread::sleep_for(100ms);
    }
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->kind, 1U);
    EXPECT_EQ(again->epoch, 2U);
    EXPECT_TRUE(third->logged("advanced", 0ms)) << text_of(folder.path() / "l2b");
    WitnessClient asker{where};
    const auto said = asker.ask(Ask::QUERY, 2, 0, 0, 1s);
    ASSERT_TRUE(said.has_value());
    EXPECT_EQ(said->epoch, 2U);
    EXPECT_EQ(said->node, 1U);
    EXPECT_EQ(second.stop(), kExitStopped);
    EXPECT_EQ(third->stop(), kExitStopped);
}

TEST(WitnessNode, TheHolderAdvancesItsOwnEpochAndAClaimOfAnEarlierOneIsRefused) {
    oeme::test::TempFolder folder{"node_witness_advance"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 100;
    const std::string where = "127.0.0.1:" + std::to_string(w.witness_port);
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    WitnessClient holder{where};
    WitnessClient claimant{where};
    EXPECT_EQ(claimant.ask(Ask::ADVANCE, 2, 1, 0, 1s).value_or(WitnessMessage{}).kind, 0U)
        << "only the holder advances";
    const auto advanced = holder.ask(Ask::ADVANCE, 1, 1, 0, 1s);
    ASSERT_TRUE(advanced.has_value());
    EXPECT_EQ(advanced->kind, 1U);
    EXPECT_EQ(advanced->epoch, 2U);
    EXPECT_EQ(advanced->node, 1U);
    ASSERT_TRUE(witness.logged("advanced"));
    EXPECT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{.kind = 1}).kind, 0U)
        << "a renewal of the epoch it left";
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(claimant.ask(Ask::CLAIM, 2, 1, 10, 1s).value_or(WitnessMessage{.kind = 1}).kind, 0U)
        << "a standby of the run before";
    const auto granted = claimant.ask(Ask::CLAIM, 2, 2, 10, 1s);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U);
    EXPECT_EQ(granted->epoch, 3U);
}

TEST(WitnessFile, IsCheckedAndOneDamagedOrOfAnotherVersionRefusesTheStart) {
    oeme::test::TempFolder folder{"witness_file"};
    const std::string path = (folder.path() / "witness.state").string();
    EXPECT_FALSE(read_witness(path).found);
    ASSERT_TRUE(save_witness(path, WitnessState{.epoch = 7, .holder = 2, .standby_whole = 0}));
    const WitnessFile read = read_witness(path);
    ASSERT_TRUE(read.state.has_value());
    EXPECT_EQ(read.version, kWitnessFileVersion);
    EXPECT_EQ(read.state->epoch, 7U);
    EXPECT_EQ(read.state->holder, 2U);
    EXPECT_EQ(read.state->standby_whole, 0U);
    EXPECT_EQ(std::filesystem::file_size(path), kWitnessFileBytes);

    {
        std::fstream file{path, std::ios::in | std::ios::out | std::ios::binary};
        file.seekp(9);
        file.put('\x55');
    }
    EXPECT_TRUE(read_witness(path).found);
    EXPECT_FALSE(read_witness(path).state.has_value());
    std::FILE* sink = std::tmpfile();
    LifecycleLog log{"witness", sink};
    EXPECT_THROW(WitnessServer(path, "127.0.0.1", 0, 100ms, 1, 1, log), std::runtime_error);

    ASSERT_TRUE(save_witness(path, WitnessState{.epoch = 5, .holder = 3, .standby_whole = 1}));
    {
        std::ifstream in{path, std::ios::binary};
        std::vector<char> raw{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
        in.close();
        const std::uint32_t other = kWitnessFileVersion + 1;
        std::memcpy(raw.data() + 4, &other, 4);
        std::vector<std::byte> bytes(raw.size());
        std::memcpy(bytes.data(), raw.data(), raw.size());
        const std::uint32_t crc = oeme::core::crc32(std::span{bytes}.first(24));
        std::memcpy(raw.data() + 24, &crc, 4);
        std::ofstream out{path, std::ios::binary | std::ios::trunc};
        out.write(raw.data(), static_cast<std::streamsize>(raw.size()));
    }
    EXPECT_TRUE(read_witness(path).found);
    EXPECT_EQ(read_witness(path).version, kWitnessFileVersion + 1);
    EXPECT_FALSE(read_witness(path).state.has_value());
    EXPECT_THROW(WitnessServer(path, "127.0.0.1", 0, 100ms, 1, 1, log), std::runtime_error);
    std::fclose(sink);
}

TEST(WitnessNode, GrantsNoClaimWhileTheHolderAnswersAlone) {
    oeme::test::TempFolder folder{"node_witness_alone"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 200;
    const std::string where = "127.0.0.1:" + std::to_string(w.witness_port);
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    WitnessClient holder{where};
    WitnessClient claimant{where};
    const auto alone = holder.ask(Ask::RENEW, 1, 1, 1, 1s);
    ASSERT_TRUE(alone.has_value());
    EXPECT_EQ(alone->kind, 1U);
    ASSERT_TRUE(witness.logged("holder_alone"));
    std::this_thread::sleep_for(300ms);
    const auto refused = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->kind, 0U) << "granted while the holder answered alone";
    EXPECT_EQ(refused->epoch, 1U);
    const auto whole = holder.ask(Ask::RENEW, 1, 1, 0, 1s);
    ASSERT_TRUE(whole.has_value());
    EXPECT_EQ(whole->kind, 1U);
    std::this_thread::sleep_for(300ms);
    const auto granted = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

bool reaches(const std::string& address, std::uint16_t port) {
    std::string error;
    return client::Connection::open(address, port, error) != nullptr;
}

TEST(ControlPorts, ListenOnlyOnTheirAddressAndOnLoopbackUnlessTold) {
    // All of 127/8 is this host's: 127.0.0.2 stands for another interface.
    oeme::test::TempFolder folder{"node_ports"};
    config::NodeConfig p = node_config(folder.path() / "p");
    EXPECT_EQ(p.replication_address, "127.0.0.1");
    EXPECT_EQ(p.metrics_address, "127.0.0.1");
    EXPECT_EQ(p.witness_listen_address, "127.0.0.1");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_address = "127.0.0.2";
    p.replication_port = free_port();
    p.metrics_port = free_port();
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_listen_address = "127.0.0.2";
    w.witness_port = free_port();

    Running primary{p, reference(), folder.path() / "plog"};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(folder.path() / "wlog");
    EXPECT_TRUE(reaches("127.0.0.2", p.replication_port));
    EXPECT_FALSE(reaches("127.0.0.1", p.replication_port));
    EXPECT_TRUE(reaches("127.0.0.1", p.metrics_port));
    EXPECT_FALSE(reaches("127.0.0.2", p.metrics_port));
    EXPECT_TRUE(reaches("127.0.0.2", static_cast<std::uint16_t>(w.witness_port)));
    EXPECT_FALSE(reaches("127.0.0.1", static_cast<std::uint16_t>(w.witness_port)));
    EXPECT_EQ(witness.stop(), kExitStopped);
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(NodeState, IsARoleAndAnEpochAndNothingElse) {
    oeme::test::TempFolder folder{"node_state"};
    const auto read = [&](const std::string& text) {
        const std::filesystem::path file = folder.path() / "node.state";
        std::ofstream{file} << text;
        return read_node_state(file);
    };
    const std::optional<NodeState> state = read("role STANDBY\nepoch 3\n");
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(state->role, "STANDBY");
    EXPECT_EQ(state->epoch, 3U);
    EXPECT_FALSE(read("role PRIMARY\n").has_value()) << "no epoch";
    EXPECT_FALSE(read("role PRIMARY\nepoch 0\n").has_value()) << "epoch 0";
    EXPECT_FALSE(read("epoch 2\n").has_value()) << "no role";
    EXPECT_FALSE(read("role PRIMARY\nepoch 2\nholder 1\n").has_value()) << "a key it does not know";
    EXPECT_FALSE(read_node_state(folder.path() / "none").has_value());
    ASSERT_TRUE(
        write_node_state(folder.path() / "written", NodeState{.role = "PRIMARY", .epoch = 7}));
    const std::optional<NodeState> written = read_node_state(folder.path() / "written");
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(written->role, "PRIMARY");
    EXPECT_EQ(written->epoch, 7U);
}

#if OEME_FAILPOINTS

struct FailpointsCleared {
    FailpointsCleared() { core::failpoint::clear_all(); }
    ~FailpointsCleared() { core::failpoint::clear_all(); }
    FailpointsCleared(const FailpointsCleared&) = delete;
    FailpointsCleared& operator=(const FailpointsCleared&) = delete;
};

TEST(NodeState, AReplacementThatFailsBeforeItsRenameLeavesTheOldStateAndSaysSo) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"node_state_fail"};
    const std::filesystem::path file = folder.path() / "node.state";
    ASSERT_TRUE(write_node_state(file, NodeState{.role = "PRIMARY", .epoch = 4}));
    core::failpoint::set("node.state.write", core::failpoint::Action::FAIL, EIO, 1, 1);
    EXPECT_FALSE(write_node_state(file, NodeState{.role = "STANDBY", .epoch = 5}));
    const std::optional<NodeState> kept = read_node_state(file);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->role, "PRIMARY");
    EXPECT_EQ(kept->epoch, 4U);
    ASSERT_TRUE(write_node_state(file, NodeState{.role = "STANDBY", .epoch = 5}));
    EXPECT_EQ(read_node_state(file)->epoch, 5U);
}

TEST(NodeStateDeathTest, AKillBetweenTheNewCopyAndItsRenameLeavesTheOldState) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"node_state_kill"};
    const std::filesystem::path file = folder.path() / "node.state";
    ASSERT_TRUE(write_node_state(file, NodeState{.role = "PRIMARY", .epoch = 4}));
    EXPECT_EXIT(
        {
            core::failpoint::set("node.state.write", core::failpoint::Action::KILL);
            static_cast<void>(write_node_state(file, NodeState{.role = "STANDBY", .epoch = 5}));
            std::exit(0);
        },
        ::testing::KilledBySignal(SIGKILL), "");
    const std::optional<NodeState> kept = read_node_state(file);
    ASSERT_TRUE(kept.has_value()) << "a kill mid-replacement must not leave the file unreadable";
    EXPECT_EQ(kept->role, "PRIMARY");
    EXPECT_EQ(kept->epoch, 4U);
    ASSERT_TRUE(write_node_state(file, NodeState{.role = "STANDBY", .epoch = 5}));
    const std::optional<NodeState> next = read_node_state(file);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(next->role, "STANDBY");
    EXPECT_EQ(next->epoch, 5U);
}

TEST(NodeFolder, ASeedWhoseInstallFailsIsTakenAgainAndTheStandbyIsWhole) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"node_seed_install"};
    auto [p, s] = replicated_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        bid_and_cancel(core, 1);
        serving.store(&core);
    };
    Running primary{p, reference(), folder.path() / "plog", hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    std::string error;
    const std::optional<client::AdminAnswer> taken = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT},
        {}, 10s, error);
    ASSERT_TRUE(taken.has_value()) << error;
    ASSERT_EQ(taken->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
        << taken->text;
    ASSERT_NE(serving.load(), nullptr);
    bid_and_cancel(*serving.load(), 21);

    core::failpoint::set("snapshot.install", core::failpoint::Action::FAIL, EIO, 1, 1);
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(standby.logged("seeded")) << text_of(folder.path() / "slog");
    const std::string said = text_of(folder.path() / "slog");
    EXPECT_NE(said.find("seed_failed"), std::string::npos) << said;
    EXPECT_EQ(said.find("\"event\":\"seeded\""), said.rfind("\"event\":\"seeded\"")) << said;
    EXPECT_GE(core::failpoint::hits("snapshot.install"), 2U);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(folder.path() / "plog");
    EXPECT_EQ(primary.stop(), kExitStopped);
    ASSERT_TRUE(standby.logged("primary_lost"));
    EXPECT_EQ(standby.stop(), kExitStopped);
    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(copy.hash, mine.hash);
    EXPECT_FALSE(std::filesystem::exists(std::filesystem::path{s.journal_dir} / "seeding"))
        << "the failed seed's folder is not left beside the run";
}

#else

TEST(NodeState, FailpointTestsNeedABuildWithFailpoints) {
    GTEST_SKIP() << "OEME_FAILPOINTS is off in this build";
}

#endif

TEST(PrimaryNode, AFencedCoreStopsTakingOrdersAndExitsHalted) {
    oeme::test::TempFolder folder{"node_fenced"};
    const config::NodeConfig c = node_config(folder.path() / "p");
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<bool> done_with_core{false};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    hooks.stopping = [&done_with_core] {
        for (int i = 0; i < 3'000 && !done_with_core.load(); ++i) {
            std::this_thread::sleep_for(10ms);
        }
    };
    Running primary{c, reference(), folder.path() / "log", hooks};
    struct Release {
        std::atomic<bool>& flag;
        ~Release() { flag.store(true); }
    } release{done_with_core};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log");
    core::PipelinedExchangeCore* core = serving.load();
    ASSERT_NE(core, nullptr);
    const auto taken = [] {
        core::OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.action = core::OrderAction::BID;
        cmd.order_type = core::OrderType::GTC;
        cmd.symbol = kSpot;
        cmd.uid = 100;
        cmd.order_id = 9'001;
        cmd.price = 10;
        cmd.reserve_bid_price = 10;
        cmd.size = 1;
        return cmd;
    }();
    for (int i = 0; i < 1'000 && !primary.node().taking(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    ASSERT_TRUE(primary.node().taking());
    const std::int64_t before = core->submit_client(taken);
    ASSERT_GE(before, 0);
    EXPECT_TRUE(core->await(before));

    core->fence("replication: the witness gave the role to a newer epoch; fenced");
    core::OrderCommand after = taken;
    after.order_id = 9'002;
    EXPECT_EQ(core->submit_client(after), core::PipelinedExchangeCore::kRefused)
        << "a fenced core took an order";
    done_with_core.store(true);
    for (int i = 0; i < 1'000 && primary.node().taking(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_FALSE(primary.node().taking()) << "a fenced primary still takes orders (/readyz)";
    EXPECT_EQ(primary.exit(), kExitHalted) << text_of(folder.path() / "log");
    const std::string said = text_of(folder.path() / "log");
    EXPECT_NE(said.find("\"event\":\"halted\""), std::string::npos) << said;
    EXPECT_NE(said.find("fenced"), std::string::npos) << said;
}

TEST(PrimaryNode, TakesNoScheduledSnapshotWithoutItsJournalAndNeedsAFolder) {
    oeme::test::TempFolder folder{"node_nojournal"};
    config::NodeConfig c = node_config(folder.path() / "p");
    c.pipeline.journaling_enabled = false;
    c.snapshot_interval_s = 1;
    {
        Running primary{c, reference(), folder.path() / "log"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log");
        std::this_thread::sleep_for(1'300ms);
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    EXPECT_EQ(text_of(folder.path() / "log").find("\"why\":\"scheduled\""), std::string::npos)
        << text_of(folder.path() / "log");
    c.journal_dir.clear();
    Running nowhere{c, reference(), folder.path() / "log2"};
    EXPECT_EQ(nowhere.exit(), kExitCannotStart);
    EXPECT_NE(text_of(folder.path() / "log2").find("journal.dir"), std::string::npos);
}

TEST(Witness, AddressesAreHostAndPort) {
    EXPECT_EQ(host_port("192.0.2.1:9100"),
              (std::pair<std::string, std::uint16_t>{"192.0.2.1", 9100}));
    EXPECT_FALSE(host_port("192.0.2.1").has_value());
    EXPECT_FALSE(host_port(":9100").has_value());
    EXPECT_FALSE(host_port("a:0").has_value());
    EXPECT_FALSE(host_port("a:70000").has_value());
    EXPECT_FALSE(host_port("a:9x").has_value());
}

core::PipelinedExchangeCore::StagePositions positions_at(std::int64_t claimed) {
    core::PipelinedExchangeCore::StagePositions p;
    p.claimed = claimed;
    p.grouping = claimed;
    p.journal = claimed;
    p.durable = claimed;
    p.replicated = claimed;
    p.results = claimed;
    p.risk = {claimed};
    p.settle = {claimed};
    p.matching = {claimed, claimed};
    return p;
}

TEST(ProgressWatch, AnIdlePrimaryProgressesAndOneThatHoldsWorkPastTheBoundDoesNot) {
    using Clock = ProgressWatch::Clock;
    ProgressWatch watch{1s};
    const Clock::time_point t0 = Clock::now();
    std::uint64_t rounds = 10;
    const auto observe = [&](const core::PipelinedExchangeCore::StagePositions& p,
                             Clock::time_point at) {
        rounds += 5;
        return watch.observe(core::primary_stages(p), rounds, at);
    };
    for (int s = 0; s <= 10; ++s) {
        EXPECT_EQ(observe(positions_at(7), t0 + std::chrono::seconds{s}), "")
            << "an idle primary stopped progressing at " << s << " s";
    }
    EXPECT_EQ(observe(positions_at(7), t0 + 1h), "");

    core::PipelinedExchangeCore::StagePositions held = positions_at(20);
    held.results = 12;
    const Clock::time_point t1 = t0 + 1h + 1s;
    EXPECT_EQ(observe(held, t1), "");
    EXPECT_EQ(observe(held, t1 + 999ms), "") << "named before the bound";
    EXPECT_EQ(observe(held, t1 + 1s), "results");
    EXPECT_EQ(observe(held, t1 + 5s), "results");
    held.results = 13;
    EXPECT_EQ(observe(held, t1 + 5s + 60ms), "");
    held.results = 20;
    EXPECT_EQ(observe(held, t1 + 6s), "");

    core::PipelinedExchangeCore::StagePositions waiting = positions_at(30);
    waiting.replicated = 20;
    waiting.results = 20;
    EXPECT_EQ(observe(waiting, t1 + 7s), "");
    EXPECT_EQ(observe(waiting, t1 + 1min), "") << "a slow standby was held against the primary";

    core::PipelinedExchangeCore::StagePositions matching = positions_at(40);
    matching.matching = {40, 31};
    matching.settle = {31};
    matching.replicated = 31;
    matching.results = 31;
    EXPECT_EQ(observe(matching, t1 + 2min), "");
    EXPECT_EQ(observe(matching, t1 + 2min + 1s), "matching 1");

    // R2 settles the last group only when the next starts, so it lags while idle.
    core::PipelinedExchangeCore::StagePositions settling = positions_at(50);
    settling.settle = {44};
    EXPECT_EQ(observe(settling, t1 + 3min), "");
    EXPECT_EQ(observe(settling, t1 + 4h), "") << "an idle primary's R2 was held against it";
}

TEST(ProgressWatch, TheReplicatorsLoopMustTurnAndOneNotRunningIsNotJudged) {
    using Clock = ProgressWatch::Clock;
    const Clock::time_point t0 = Clock::now();
    const auto idle = core::primary_stages(positions_at(5));
    {
        ProgressWatch watch{1s};
        EXPECT_EQ(watch.observe(idle, std::nullopt, t0), "");
        EXPECT_EQ(watch.observe(idle, std::nullopt, t0 + 1h), "")
            << "a loop that does not run was judged";
        EXPECT_EQ(watch.observe(idle, 100, t0 + 1h), "");
        EXPECT_EQ(watch.observe(idle, 100, t0 + 1h + 999ms), "")
            << "a loop that started late was not given the whole bound";
        EXPECT_EQ(watch.observe(idle, 100, t0 + 1h + 1s), "replication");
        EXPECT_EQ(watch.observe(idle, 101, t0 + 1h + 1s + 1ms), "") << "turning again";
        EXPECT_EQ(watch.observe(idle, 101, t0 + 1h + 2s), "");
        EXPECT_EQ(watch.observe(idle, 101, t0 + 1h + 2s + 1ms), "replication");
        EXPECT_EQ(watch.observe(idle, std::nullopt, t0 + 1h + 3s), "") << "the loop ended";
    }
    {
        ProgressWatch watch{1s};
        core::PipelinedExchangeCore::StagePositions held = positions_at(9);
        held.durable = 4;
        held.replicated = 4;
        held.results = 4;
        const auto stages = core::primary_stages(held);
        EXPECT_EQ(watch.observe(stages, 7, t0), "");
        EXPECT_EQ(watch.observe(stages, 7, t0 + 1s), "durable") << "the stage is named first";
    }
}

std::string key_file(const std::filesystem::path& file,
                     const char* byte,
                     std::filesystem::perms mode = std::filesystem::perms::owner_read
                                                   | std::filesystem::perms::owner_write) {
    {
        std::ofstream out{file};
        for (int i = 0; i < 32; ++i) {
            out << byte;
        }
        out << "\n";
    }
    std::filesystem::permissions(file, mode);
    return file.string();
}

core::PeerKey peer_key(std::uint8_t fill) {
    core::PeerKey key;
    key.secret.assign(core::kPeerKeyMinBytes, std::byte{fill});
    key.cluster = "oeme";
    return key;
}

struct ServingWitness {
    ServingWitness(const std::filesystem::path& folder,
                   core::PeerKey key,
                   WitnessLimits limits = {})
        : file{std::fopen((folder / "wlog").c_str(), "a")},
          log{"witness", file},
          server{(folder / "witness.state").string(),
                 "127.0.0.1",
                 0,
                 200ms,
                 1,
                 1,
                 log,
                 std::move(key),
                 limits},
          thread{[this] { server.run(stop); }} {}
    ~ServingWitness() {
        stop.store(true);
        thread.join();
        std::fclose(file);
    }
    ServingWitness(const ServingWitness&) = delete;
    ServingWitness& operator=(const ServingWitness&) = delete;

    std::string where() const { return "127.0.0.1:" + std::to_string(server.port()); }

    std::FILE* file;
    LifecycleLog log;
    WitnessServer server;
    std::atomic<bool> stop{false};
    std::thread thread;
};

bool read_all(core::ReplicationLink& link, std::span<std::byte> into) {
    std::size_t have = 0;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (have < into.size() && std::chrono::steady_clock::now() < deadline) {
        const std::ptrdiff_t got = link.receive(into.subspan(have));
        if (got < 0) {
            return false;
        }
        if (got == 0) {
            std::this_thread::sleep_for(100us);
        }
        have += static_cast<std::size_t>(got);
    }
    return have == into.size();
}

bool closes(core::ReplicationLink& link) {
    std::array<std::byte, 256> buffer{};
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < deadline) {
        const std::ptrdiff_t got = link.receive(buffer);
        if (got < 0) {
            return true;
        }
        std::this_thread::sleep_for(100us);
    }
    return false;
}

std::array<std::byte, kWitnessProvedAskBytes> proved_ask(const core::PeerKey& key,
                                                         const core::PeerNonce& challenge,
                                                         std::uint64_t count,
                                                         const WitnessMessage& ask) {
    std::array<std::byte, kWitnessProvedAskBytes> out{};
    encode_witness(ask, out.data());
    const core::PeerNonce nonce = core::fresh_nonce();
    std::memcpy(out.data() + kWitnessBytes, &count, sizeof(count));
    std::ranges::copy(nonce, out.begin() + kWitnessBytes + 8);
    const core::Sha256::Digest tag =
        witness_tag(key, false, challenge, count, nonce, std::span{out}.first(kWitnessBytes));
    std::ranges::copy(tag, out.begin() + kWitnessBytes + 8 + core::kPeerNonceBytes);
    return out;
}

core::PeerNonce challenge_of(core::ReplicationLink& link) {
    std::array<std::byte, kWitnessChallengeBytes> hello{};
    EXPECT_TRUE(read_all(link, hello));
    std::uint32_t magic = 0;
    std::memcpy(&magic, hello.data(), sizeof(magic));
    EXPECT_EQ(magic, kWitnessChallenge);
    core::PeerNonce out{};
    std::ranges::copy(std::span{hello}.subspan(8), out.begin());
    return out;
}

TEST(WitnessAuth, AWitnessWithAKeyAnswersOnlyQuestionsThatProveIt) {
    oeme::test::TempFolder folder{"witness_auth"};
    ServingWitness witness{folder.path(), peer_key(1)};
    WitnessClient holder{witness.where(), peer_key(1)};
    for (int i = 0; i < 3; ++i) {
        const auto renewed = holder.ask(Ask::RENEW, 1, 1, 0, 1s);
        ASSERT_TRUE(renewed.has_value()) << "renewal " << i;
        EXPECT_EQ(renewed->kind, 1U);
    }
    WitnessClient plain{witness.where()};
    EXPECT_FALSE(plain.ask(Ask::RENEW, 1, 1, 0, 300ms).has_value())
        << "a question that proves nothing was answered";
    std::this_thread::sleep_for(300ms);
    WitnessClient stranger{witness.where(), peer_key(2)};
    EXPECT_FALSE(stranger.ask(Ask::CLAIM, 2, 1, 10, 300ms).has_value());
    EXPECT_GE(witness.server.refused(), 1U);
    EXPECT_EQ(witness.server.state().epoch, 1U) << "a stranger was granted the role";
    WitnessClient claimant{witness.where(), peer_key(1)};
    const auto granted = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U);
    EXPECT_EQ(granted->epoch, 2U);
}

TEST(WitnessAuth, AQuestionHeardBeforeIsRefusedOnItsLinkAndOnAnother) {
    oeme::test::TempFolder folder{"witness_replay"};
    const core::PeerKey key = peer_key(1);
    ServingWitness witness{folder.path(), key};
    std::unique_ptr<core::ReplicationLink> first =
        core::tcp_connect("127.0.0.1", witness.server.port(), 1s);
    ASSERT_NE(first, nullptr);
    const core::PeerNonce challenge = challenge_of(*first);
    const auto claim = proved_ask(key, challenge, 1,
                                  WitnessMessage{.magic = kWitnessAsk,
                                                 .kind = static_cast<std::uint32_t>(Ask::CLAIM),
                                                 .node = 2,
                                                 .lease_ms = 0,
                                                 .epoch = 1,
                                                 .applied = 10});
    ASSERT_TRUE(first->send(claim));
    std::array<std::byte, kWitnessProvedSayBytes> say{};
    ASSERT_TRUE(read_all(*first, say));
    EXPECT_EQ(decode_witness(say.data()).kind, 0U);
    ASSERT_TRUE(first->send(claim));
    EXPECT_TRUE(closes(*first)) << "a question heard twice on one link";
    EXPECT_EQ(witness.server.refused(), 1U);

    std::this_thread::sleep_for(300ms);
    std::unique_ptr<core::ReplicationLink> second =
        core::tcp_connect("127.0.0.1", witness.server.port(), 1s);
    ASSERT_NE(second, nullptr);
    static_cast<void>(challenge_of(*second));
    ASSERT_TRUE(second->send(claim));
    EXPECT_TRUE(closes(*second)) << "a question of another link";
    EXPECT_EQ(witness.server.refused(), 2U);
    EXPECT_EQ(witness.server.state().epoch, 1U) << "a recorded claim moved the epoch";
}

TEST(WitnessAuth, AnAnswerRecordedOnceIsNotBelievedAgain) {
    const core::PeerKey key = peer_key(1);
    core::TcpEndpoint fake{0, "127.0.0.1"};
    const std::string where = "127.0.0.1:" + std::to_string(fake.port());
    const core::PeerNonce challenge = core::fresh_nonce();
    std::array<std::byte, kWitnessProvedSayBytes> recorded{};
    const auto serve = [&](bool replay) {
        std::unique_ptr<core::ReplicationLink> link = fake.accept(2s);
        ASSERT_NE(link, nullptr);
        std::array<std::byte, kWitnessChallengeBytes> hello{};
        std::memcpy(hello.data(), &kWitnessChallenge, sizeof(kWitnessChallenge));
        std::ranges::copy(challenge, hello.begin() + 8);
        ASSERT_TRUE(link->send(hello));
        std::array<std::byte, kWitnessProvedAskBytes> ask{};
        ASSERT_TRUE(read_all(*link, ask));
        if (!replay) {
            std::uint64_t count = 0;
            std::memcpy(&count, ask.data() + kWitnessBytes, sizeof(count));
            core::PeerNonce nonce{};
            std::ranges::copy(std::span{ask}.subspan(kWitnessBytes + 8, core::kPeerNonceBytes),
                              nonce.begin());
            encode_witness(WitnessMessage{.magic = kWitnessSay,
                                          .kind = 1,
                                          .node = 2,
                                          .lease_ms = 200,
                                          .epoch = 2,
                                          .applied = 0},
                           recorded.data());
            const core::Sha256::Digest tag = witness_tag(key, true, challenge, count, nonce,
                                                         std::span{recorded}.first(kWitnessBytes));
            std::ranges::copy(tag, recorded.begin() + kWitnessBytes);
        }
        ASSERT_TRUE(link->send(recorded));
        std::this_thread::sleep_for(100ms);
    };
    {
        std::thread witness{serve, false};
        WitnessClient claimant{where, key};
        const auto granted = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
        witness.join();
        ASSERT_TRUE(granted.has_value()) << "the answer made for the question was not taken";
        EXPECT_EQ(granted->kind, 1U);
    }
    std::thread witness{serve, true};
    WitnessClient claimant{where, key};
    EXPECT_FALSE(claimant.ask(Ask::CLAIM, 2, 1, 10, 1s).has_value())
        << "a recorded grant was believed";
    witness.join();
}

TEST(PeerAuthNode, APrimaryAndItsStandbyOfOneKeyFollowAndAStandbyOfAnotherIsRefused) {
    oeme::test::TempFolder folder{"node_keyed"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    p.replication_key_file = key_file(folder.path() / "cluster.key", "5a");
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

    Running primary{p, reference(), folder.path() / "plog"};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    EXPECT_TRUE(primary.logged("peers_authenticated", 0ms));
    {
        Running standby{s, {}, folder.path() / "slog"};
        ASSERT_TRUE(standby.logged("primary_connected")) << text_of(folder.path() / "slog");
        ASSERT_TRUE(primary.logged("standby_whole")) << text_of(folder.path() / "plog");
        EXPECT_EQ(standby.stop(), kExitStopped);
    }
    config::NodeConfig other = s;
    other.journal_dir = (folder.path() / "o").string();
    other.replication_key_file = key_file(folder.path() / "other.key", "a5");
    Running stranger{other, {}, folder.path() / "olog"};
    ASSERT_TRUE(stranger.logged("primary_refused")) << text_of(folder.path() / "olog");
    ASSERT_TRUE(primary.logged("standby_refused")) << text_of(folder.path() / "plog");
    EXPECT_EQ(stranger.stop(), kExitStopped);
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(PeerAuthNode, AKeyFileOthersMayReadStopsTheNodeAndNoKeyFileIsSaidAtTheStart) {
    oeme::test::TempFolder folder{"node_key_mode"};
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.replication_port = free_port();
    p.replication_key_file =
        key_file(folder.path() / "cluster.key", "5a",
                 std::filesystem::perms::owner_read | std::filesystem::perms::owner_write
                     | std::filesystem::perms::others_read);
    {
        Running open{p, reference(), folder.path() / "log"};
        EXPECT_EQ(open.exit(), kExitCannotStart);
        EXPECT_NE(text_of(folder.path() / "log").find("chmod 600"), std::string::npos)
            << text_of(folder.path() / "log");
    }
    p.replication_key_file.clear();
    Running plain{p, reference(), folder.path() / "log2"};
    ASSERT_TRUE(plain.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_TRUE(plain.logged("peers_unauthenticated", 0ms));
    EXPECT_EQ(plain.stop(), kExitStopped);
}

TEST(StandbyNode, WithOneOfThreeWitnessesAwayTheStandbyIsStillGrantedTheLine) {
    oeme::test::TempFolder folder{"node_quorum_failover"};
    std::vector<std::unique_ptr<Running>> witnesses;
    std::string where;
    for (int i = 0; i < 3; ++i) {
        config::NodeConfig w;
        w.role = "WITNESS";
        w.journal_dir = (folder.path() / ("w" + std::to_string(i))).string();
        w.witness_port = free_port();
        where += (i == 0 ? "" : ",") + std::string{"127.0.0.1:"} + std::to_string(w.witness_port);
        if (i < 2) {
            witnesses.push_back(std::make_unique<Running>(
                w, config::ReferenceData{}, folder.path() / ("wlog" + std::to_string(i))));
            ASSERT_TRUE(witnesses.back()->logged("witness_ready"));
        }
    }
    auto [p, s] = replicated_pair(folder.path());
    p.witness_address = where;
    s.witness_address = where;
    s.standby_silence_ms = 300;
    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog");
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("granted")) << text_of(folder.path() / "slog");
    ASSERT_TRUE(standby.logged("serving")) << text_of(folder.path() / "slog");
    EXPECT_EQ(standby.node().epoch(), 2U);
    EXPECT_EQ(standby.stop(), kExitStopped);
    for (auto& w : witnesses) {
        EXPECT_EQ(w->stop(), kExitStopped);
    }
}

TEST(ReplicaMetrics, TheShippersCountersAreExportedWithTheirTypes) {
    std::string text;
    shipper_metrics(text, core::JournalShipper::Counters{.connections = 3,
                                                         .connected = 2,
                                                         .frames = 40,
                                                         .bytes = 4'096,
                                                         .seeds = 1,
                                                         .next_runs = 5,
                                                         .seeds_needed = 6,
                                                         .refused = 7,
                                                         .behind = 1'234});
    for (const char* line :
         {"# TYPE oeme_replica_connected gauge\noeme_replica_connected 2\n",
          "# TYPE oeme_replica_sent gauge\noeme_replica_sent 1234\n",
          "# TYPE oeme_replica_connections_total counter\n"
          "oeme_replica_connections_total 3\n",
          "# TYPE oeme_replica_frames_total counter\noeme_replica_frames_total 40\n",
          "# TYPE oeme_replica_bytes_total counter\noeme_replica_bytes_total 4096\n",
          "# TYPE oeme_replica_seeds_total counter\noeme_replica_seeds_total 1\n",
          "# TYPE oeme_replica_next_runs_total counter\n"
          "oeme_replica_next_runs_total 5\n",
          "# TYPE oeme_replica_seeds_needed_total counter\n"
          "oeme_replica_seeds_needed_total 6\n",
          "# TYPE oeme_replica_refused_total counter\n"
          "oeme_replica_refused_total 7\n"}) {
        EXPECT_NE(text.find(line), std::string::npos) << line << "\nin\n" << text;
    }
    std::string none;
    shipper_metrics(none, core::JournalShipper::Counters{});
    EXPECT_NE(none.find("oeme_replica_sent -1\n"), std::string::npos) << none;
    EXPECT_NE(none.find("oeme_replica_connected 0\n"), std::string::npos) << none;
}

TEST(ReplicaNode, IsSeededFollowsWhatIsAnsweredHoldsThePrimarysStateAndIsPromotedOnlyByHand) {
    oeme::test::TempFolder folder{"node_replica"};
    config::NodeConfig p = node_config(folder.path() / "p");
    p.replication_async_port = free_port();
    config::NodeConfig r = p;
    r.role = "REPLICA";
    r.node_id = 3;
    r.journal_dir = (folder.path() / "r").string();
    r.replication_async_port = 0;
    r.standby_of = "127.0.0.1:" + std::to_string(p.replication_async_port);
    NodeHooks hooks;
    hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            bid_and_cancel(core, 1);
        }
    };
    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog", hooks);
    ASSERT_TRUE(primary->logged("replicas_listening")) << text_of(folder.path() / "plog");
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog");
    Running replica{r, {}, folder.path() / "rlog"};
    ASSERT_TRUE(replica.logged("seeded")) << text_of(folder.path() / "rlog");
    ASSERT_TRUE(replica.logged("primary_connected")) << text_of(folder.path() / "rlog");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(replica.logged("primary_lost")) << text_of(folder.path() / "rlog");
    std::this_thread::sleep_for(300ms);
    EXPECT_FALSE(replica.logged("promoted", 0ms));
    EXPECT_EQ(replica.node().role(), "REPLICA");
    EXPECT_EQ(replica.stop(), kExitStopped);
    const std::optional<NodeState> kept = read_node_state(folder.path() / "r" / "node.state");
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->role, "REPLICA") << "seeded, it stays a replica across a restart";

    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(r);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(copy.hash, mine.hash);
    EXPECT_EQ(copy.sequence, mine.sequence);

    Running again{r, {}, folder.path() / "rlog2"};
    ASSERT_TRUE(again.logged("following")) << text_of(folder.path() / "rlog2");
    EXPECT_FALSE(again.logged("seeding", 0ms)) << text_of(folder.path() / "rlog2");
    again.signals().promote.store(true);
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "rlog2");
    EXPECT_EQ(again.node().epoch(), 2U);
    EXPECT_EQ(again.node().role(), "PRIMARY");
    EXPECT_EQ(text_of(folder.path() / "rlog2").find("old_primary_told"), std::string::npos);
    EXPECT_EQ(again.stop(), kExitStopped);
}

TEST(ReplicaNode, FollowsThePromotedStandbyIntoTheNextRunWithoutASeed) {
    oeme::test::TempFolder folder{"node_replica_failover"};
    auto [p, s] = replicated_pair(folder.path());
    p.replication_async_port = free_port();
    s.replication_async_port = free_port();
    config::NodeConfig r = s;
    r.role = "REPLICA";
    r.node_id = 3;
    r.journal_dir = (folder.path() / "r").string();
    r.replication_port = free_port();
    r.replication_async_port = 0;
    r.standby_of = "127.0.0.1:" + std::to_string(p.replication_async_port)
                   + ",127.0.0.1:" + std::to_string(s.replication_async_port);
    NodeHooks hooks;
    hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        bid_and_cancel(core, epoch == 1 ? 1 : 21);
    };
    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog", hooks);
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog", hooks};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog");
    Running replica{r, {}, folder.path() / "rlog"};
    ASSERT_TRUE(replica.logged("primary_connected")) << text_of(folder.path() / "rlog");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(folder.path() / "slog");
    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("serving")) << text_of(folder.path() / "slog");
    ASSERT_TRUE(replica.logged("next_run")) << text_of(folder.path() / "rlog") << "\n"
                                            << text_of(folder.path() / "slog");
    const std::string followed = text_of(folder.path() / "rlog");
    EXPECT_EQ(followed.find("\"event\":\"seeded\""), followed.rfind("\"event\":\"seeded\""))
        << "seeded once, as it began with nothing: " << followed;
    std::this_thread::sleep_for(500ms);
    EXPECT_EQ(standby.stop(), kExitStopped);
    ASSERT_TRUE(replica.logged("primary_lost"));
    EXPECT_EQ(replica.stop(), kExitStopped);
    const FolderState promoted = folder_state(s);
    const FolderState copy = folder_state(r);
    ASSERT_TRUE(promoted.error.empty()) << promoted.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(promoted.epoch, 2U);
    EXPECT_EQ(copy.epoch, 2U);
    EXPECT_EQ(copy.role, "REPLICA");
    EXPECT_EQ(copy.hash, promoted.hash);
}

TEST(StandbyNode, PromotedWhileItsPrimaryStillServesItFencesThatPrimary) {
    for (const bool keyed : {true, false}) {
        oeme::test::TempFolder folder{"node_fence"};
        const std::uint16_t primary_port = free_port();
        config::NodeConfig p = node_config(folder.path() / "p");
        p.pipeline.replication = true;
        p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
        p.pipeline.replica_loss_timeout = 200ms;
        p.replication_port = primary_port;
        if (keyed) {
            p.replication_key_file = key_file(folder.path() / "cluster.key", "3c");
        }
        config::NodeConfig s = p;
        s.role = "STANDBY";
        s.node_id = 2;
        s.journal_dir = (folder.path() / "s").string();
        s.replication_port = free_port();
        s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

        Running primary{p, reference(), folder.path() / "plog"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
        Running standby{s, {}, folder.path() / "slog"};
        ASSERT_TRUE(primary.logged("standby_whole")) << text_of(folder.path() / "plog");
        standby.signals().promote.store(true);
        ASSERT_TRUE(standby.logged("promoted")) << text_of(folder.path() / "slog");
        EXPECT_NE(text_of(folder.path() / "slog").find("\"reached\":1"), std::string::npos)
            << text_of(folder.path() / "slog");
        EXPECT_EQ(primary.exit(), kExitHalted)
            << (keyed ? "keyed: " : "no key: ") << text_of(folder.path() / "plog");
        EXPECT_EQ(standby.stop(), kExitStopped);
    }
}

TEST(WitnessNode, WithTheClusterKeyAPrimaryHoldsTheLeaseOfAWitnessThatHasIt) {
    oeme::test::TempFolder folder{"node_witness_keyed"};
    const std::string key = key_file(folder.path() / "cluster.key", "71");
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.replication_key_file = key;
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(folder.path() / "wlog");
    EXPECT_TRUE(witness.logged("peers_authenticated", 0ms));
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.replication_port = free_port();
    p.witness_address = "127.0.0.1:" + std::to_string(w.witness_port);
    p.replication_key_file = key;
    Running primary{p, reference(), folder.path() / "plog"};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    EXPECT_FALSE(witness.logged("witness_refused", 0ms)) << text_of(folder.path() / "wlog");
    EXPECT_EQ(primary.stop(), kExitStopped);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

void leave_cut_short(const config::NodeConfig& c,
                     const std::vector<std::pair<std::int64_t, core::SnapshotModule>>& parts,
                     const std::vector<std::int64_t>& journals) {
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    const std::vector<std::byte> body(16, std::byte{0x42});
    for (const auto& [id, module] : parts) {
        ASSERT_TRUE(store.store(id, 1, 1, module, 0, body)) << id;
    }
    for (const std::int64_t base : journals) {
        std::ofstream{store.journal_path(base, 1)}.close();
        ASSERT_FALSE(store.journal_partitions(base).empty()) << base;
    }
}

TEST(PrimaryNode, TheNextSnapshotIdIsPastEveryPartAndJournal) {
    oeme::test::TempFolder folder{"node_next_id"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.snapshot_keep = 0;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    {
        core::FileSnapshotStorage store{run_folder(c, 1), c.name};
        ASSERT_EQ(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0),
                  (std::vector<std::int64_t>{0, 1}));
    }
    ASSERT_NO_FATAL_FAILURE(leave_cut_short(c,
                                            {{3, core::SnapshotModule::MATCHING_ENGINE},
                                             {4, core::SnapshotModule::RISK_ENGINE},
                                             {5, core::SnapshotModule::SESSIONS}},
                                            {7}));
    {
        Running primary{c, reference(), folder.path() / "log2"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log2");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    const std::string log = text_of(folder.path() / "log2");
    EXPECT_NE(log.find("\"event\":\"recovered\",\"snapshot\":1"), std::string::npos) << log;
    EXPECT_NE(log.find("\"event\":\"snapshot\",\"id\":8,"), std::string::npos)
        << "the stop snapshot is not past base 7's journal\n"
        << log;
    EXPECT_EQ(log.find("snapshot_failed"), std::string::npos) << log;
    {
        core::FileSnapshotStorage store{run_folder(c, 1), c.name};
        EXPECT_EQ(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0),
                  (std::vector<std::int64_t>{0, 1, 8}));
    }

    ASSERT_NO_FATAL_FAILURE(leave_cut_short(c, {{9, core::SnapshotModule::RISK_ENGINE}}, {}));
    {
        Running primary{c, reference(), folder.path() / "log3"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log3");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    const std::string third = text_of(folder.path() / "log3");
    EXPECT_NE(third.find("\"event\":\"recovered\",\"snapshot\":8"), std::string::npos) << third;
    EXPECT_NE(third.find("\"event\":\"snapshot\",\"id\":10,"), std::string::npos)
        << "the stop snapshot is not past the risk part of 9\n"
        << third;
    EXPECT_EQ(third.find("snapshot_failed"), std::string::npos) << third;
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    EXPECT_EQ(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0),
              (std::vector<std::int64_t>{0, 1, 8, 10}));
}

TEST(PrimaryNode, RetentionDropsTheJournalOfABaseOlderThanTheOldestKept) {
    oeme::test::TempFolder folder{"node_retain_base"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.snapshot_keep = 1;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    ASSERT_NO_FATAL_FAILURE(leave_cut_short(c, {{5, core::SnapshotModule::RISK_ENGINE}}, {5}));
    {
        Running primary{c, reference(), folder.path() / "log2"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log2");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    {
        core::FileSnapshotStorage store{run_folder(c, 1), c.name};
        ASSERT_EQ(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0),
                  (std::vector<std::int64_t>{6}))
            << text_of(folder.path() / "log2");
        EXPECT_FALSE(store.exists(5, core::SnapshotModule::RISK_ENGINE, 0));
        EXPECT_TRUE(store.journal_partitions(5).empty()) << "the journal of base 5 was kept";
        for (const std::int64_t base : store.journal_base_ids()) {
            EXPECT_GE(base, 6) << "a journal older than the oldest snapshot kept";
        }
    }

    c.snapshot_keep = 2;
    ASSERT_NO_FATAL_FAILURE(leave_cut_short(c, {}, {8}));
    {
        Running primary{c, reference(), folder.path() / "log3"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log3");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    ASSERT_EQ(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0),
              (std::vector<std::int64_t>{6, 9}))
        << text_of(folder.path() / "log3");
    EXPECT_FALSE(store.journal_partitions(8).empty()) << "a base after the oldest kept was dropped";
}

constexpr auto kTaken = static_cast<std::int32_t>(core::CommandResultCode::SUCCESS);
constexpr auto kAcceptedResult = static_cast<std::int32_t>(core::CommandResultCode::ACCEPTED);
constexpr auto kFieldResult = static_cast<std::int32_t>(wire::GatewayResult::FIELD);

TEST(ReferenceChange, SpecDifferencesNameTheFeeModeAndARefusalSaysSo) {
    const core::CoreSymbolSpecification was = reference().symbols[0].spec;
    core::CoreSymbolSpecification to = was;
    to.fee_mode = core::FeeMode::BPS;
    EXPECT_EQ(spec_differences(was, to), (std::vector<std::string>{"fee_mode"}));
    config::ReferenceData file = reference();
    file.symbols[0].spec.fee_mode = core::FeeMode::BPS;
    const ReferenceChange change = reference_change(known_of(reference()), file, 7);
    EXPECT_EQ(change.refused, (std::vector<std::string>{
                                  "symbol 240: fee_mode changed; refused, nothing done for it"}));
    EXPECT_TRUE(change.commands.empty());
    EXPECT_TRUE(change.added.symbols.empty());
}

constexpr std::string_view kSpotInFile = R"(
[[symbol]]
id = 240
base_currency = 11
quote_currency = 15
base_scale = 100
quote_scale = 10
taker_fee = 2
maker_fee = 1
)";

constexpr std::string_view kFuturesInFile = R"(
[[symbol]]
id = 300
type = "FUTURES_CONTRACT"
base_currency = 11
quote_currency = 15
base_scale = 1
quote_scale = 1
taker_fee = 1
margin_buy = 2200
margin_sell = 3210
status = "HALTED"
shard = 1
)";

constexpr std::string_view kAddedSpot = R"(
[[symbol]]
id = 241
base_currency = 11
quote_currency = 15
base_scale = 100
quote_scale = 10
taker_fee = 2
maker_fee = 1
)";

constexpr std::string_view kAddedFutures = R"(
[[symbol]]
id = 301
type = "FUTURES_CONTRACT"
base_currency = 11
quote_currency = 15
base_scale = 1
quote_scale = 1
taker_fee = 1
margin_buy = 2200
margin_sell = 3210
expiry_time = 1
shard = 1
)";

config::ReferenceData spot_reference() {
    config::ReferenceData data = reference();
    std::erase_if(data.symbols, [](const config::ReferenceSymbol& symbol) {
        return symbol.spec.symbol_id == kFutures;
    });
    return data;
}

config::ReferenceData statuses_reference() {
    config::ReferenceData data = reference();
    const config::ReferenceSymbol spot = data.symbols[0];
    for (const auto& [id, status] : {std::pair<std::int32_t, const char*>{241, "AUCTION"},
                                     std::pair<std::int32_t, const char*>{242, "CLOSED"},
                                     std::pair<std::int32_t, const char*>{243, "HALTED"},
                                     std::pair<std::int32_t, const char*>{244, "DELISTED"}}) {
        config::ReferenceSymbol symbol = spot;
        symbol.spec.symbol_id = id;
        symbol.status = status;
        data.symbols.push_back(symbol);
    }
    return data;
}

using StatusSet = std::pair<std::int32_t, core::SymbolStatus>;

/// Read from the results rather than from a book another thread owns.
class StatusesTaken {
public:
    void on_result(const core::OrderCommand& cmd) {
        if (cmd.command != OrderCommandType::SET_SYMBOL_STATUS
            || cmd.result_code != core::CommandResultCode::SUCCESS || cmd.size < INT8_MIN
            || cmd.size > INT8_MAX) {
            return;
        }
        const std::optional<core::SymbolStatus> status =
            core::from_code<core::SymbolStatus>(static_cast<std::int8_t>(cmd.size));
        if (!status.has_value()) {
            return;
        }
        const std::lock_guard lock{mutex_};
        taken_.emplace_back(cmd.symbol, *status);
    }

    [[nodiscard]] std::vector<StatusSet> taken() const {
        const std::lock_guard lock{mutex_};
        return taken_;
    }

private:
    mutable std::mutex mutex_;
    std::vector<StatusSet> taken_;
};

template <class Done>
bool eventually(Done done, std::chrono::milliseconds wait = 30s) {
    const auto deadline = std::chrono::steady_clock::now() + wait;
    while (!done()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(5ms);
    }
    return true;
}

std::string log_line(const std::filesystem::path& file, std::string_view event) {
    const std::string needle = "\"event\":\"" + std::string{event} + "\"";
    std::ifstream in{file};
    for (std::string line; std::getline(in, line);) {
        if (line.find(needle) != std::string::npos) {
            return line;
        }
    }
    return {};
}

std::int64_t number_in(const std::string& line, std::string_view key) {
    const std::string needle = "\"" + std::string{key} + "\":";
    const std::size_t at = line.find(needle);
    if (at == std::string::npos) {
        return std::numeric_limits<std::int64_t>::min();
    }
    return std::stoll(line.substr(at + needle.size()));
}

core::OrderCommand gtc(std::int32_t symbol,
                       std::int64_t id,
                       std::int64_t uid,
                       core::OrderAction action,
                       std::int64_t price,
                       std::int64_t size) {
    core::OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_type = core::OrderType::GTC;
    cmd.symbol = symbol;
    cmd.order_id = id;
    cmd.uid = uid;
    cmd.action = action;
    cmd.price = price;
    cmd.reserve_bid_price = action == core::OrderAction::BID ? price : 0;
    cmd.size = size;
    return cmd;
}

class AdminPrimary {
    oeme::test::TempFolder folder_;
    config::ReferenceData data_;

public:
    AdminPrimary(const std::string& label, config::ReferenceData data)
        : folder_{label}, data_{std::move(data)}, c{node_config(folder_.path() / "data")} {
        c.admin = true;
        c.reference = (folder_.path() / "reference.toml").string();
    }

    config::NodeConfig c;
    std::function<void(const core::OrderCommand&)> on_result;
    StatusesTaken statuses;

    [[nodiscard]] ::testing::AssertionResult start() {
        if (!std::filesystem::exists(c.reference)) {
            std::ofstream{c.reference} << "# written again by the test\n";
        }
        NodeHooks hooks;
        hooks.serving = [this](core::PipelinedExchangeCore& serving, std::uint64_t) {
            core_.store(&serving);
        };
        hooks.results = [this](const core::OrderCommand& cmd, const core::EventPoolView&) {
            statuses.on_result(cmd);
            if (on_result) {
                on_result(cmd);
            }
        };
        node_ = std::make_unique<Running>(c, data_, log_path(), std::move(hooks));
        if (!node_->logged("serving") || core_.load() == nullptr) {
            return ::testing::AssertionFailure() << text_of(log_path());
        }
        return ::testing::AssertionSuccess();
    }

    [[nodiscard]] core::PipelinedExchangeCore& engine() const { return *core_.load(); }
    [[nodiscard]] const std::filesystem::path& folder() const { return folder_.path(); }
    [[nodiscard]] std::filesystem::path log_path() const { return folder_.path() / "log"; }
    [[nodiscard]] std::string log_text() const { return text_of(log_path()); }
    [[nodiscard]] std::uint16_t feed_port() { return node_->node().feed_port(); }
    [[nodiscard]] std::uint16_t gateway_port() { return node_->node().gateway_port(); }
    [[nodiscard]] std::string liveness() const { return node_->node().liveness(); }
    [[nodiscard]] bool logged(std::string_view event, std::chrono::milliseconds wait = 30s) const {
        return node_->logged(event, wait);
    }
    int stop() { return node_->stop(); }
    void signal_stop() { node_->signals().stop.store(true); }

    void write_reference(const std::string& text) const {
        std::ofstream file{c.reference, std::ios::trunc};
        file << text;
    }

    [[nodiscard]] client::AdminAnswer ask(const wire::AdminRequest& request) const {
        std::string error;
        const std::optional<client::AdminAnswer> answer =
            client::ask_admin(c.journal_dir + "/admin.sock", request, {}, 30s, error);
        EXPECT_TRUE(answer.has_value()) << error;
        return answer.value_or(client::AdminAnswer{.result = 1, .text = error});
    }

    [[nodiscard]] bool settle() const { return engine().await(engine().claimed()); }

    void fund_base(std::int64_t uid, std::int64_t transaction) const {
        const client::AdminAnswer funded = ask({.action = wire::AdminAction::ADJUST_BALANCE,
                                                .uid = uid,
                                                .value = 1'000,
                                                .transaction = transaction,
                                                .currency = 11});
        ASSERT_EQ(funded.result, kTaken) << funded.text;
    }

private:
    std::atomic<core::PipelinedExchangeCore*> core_{nullptr};
    std::unique_ptr<Running> node_;
};

TEST(PrimaryNode, AReloadThatChangesASymbolsFeeModeIsRefusedNamingIt) {
    AdminPrimary p{"node_fee_mode", reference()};
    ASSERT_TRUE(p.start());
    std::string spot{kSpotInFile};
    spot += "fee_mode = \"BPS\"\n";
    p.write_reference(spot + std::string{kFuturesInFile});
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(reloaded.result, kFieldResult) << reloaded.text;
    EXPECT_NE(reloaded.text.find("symbol 240: fee_mode changed; refused"), std::string::npos)
        << reloaded.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

template <class Done>
bool polled_until(client::Subscriber& s, Done done) {
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (!done()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        s.poll(50ms);
    }
    return true;
}

TEST(PrimaryNode, TheFeedServesASymbolAddedByReloadFromItsFirstEvent) {
    AdminPrimary p{"node_feed_add", reference()};
    p.c.feed_address = "127.0.0.1";
    p.c.feed_port = free_port();
    p.c.feed_stats_ms = 50;
    ASSERT_TRUE(p.start());
    std::string error;
    auto connection = client::Connection::open("127.0.0.1", p.feed_port(), error);
    ASSERT_NE(connection, nullptr) << error;
    client::Subscriber sub{std::move(connection)};
    ASSERT_TRUE(sub.subscribe(241, 5));
    ASSERT_TRUE(polled_until(sub, [&sub] { return sub.rejected() == 1; }))
        << "a symbol not listed yet was served";

    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile}
                      + std::string{kAddedSpot});
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    ASSERT_EQ(reloaded.result, kTaken) << reloaded.text;
    EXPECT_NE(reloaded.text.find("added 241"), std::string::npos) << reloaded.text;

    // The feed thread may refuse a subscription read before it takes the symbol: ask again.
    std::uint64_t refused = sub.rejected();
    ASSERT_TRUE(sub.subscribe(241, 5, true, false, false, false, true));
    ASSERT_TRUE(polled_until(sub, [&sub, &refused] {
        if (sub.rejected() > refused) {
            refused = sub.rejected();
            EXPECT_TRUE(sub.subscribe(241, 5, true, false, false, false, true));
        }
        const client::Book* book = sub.book(241);
        return book != nullptr && book->whole && sub.statistics(241).has_value();
    })) << "no snapshot of the symbol added";
    EXPECT_TRUE(sub.book(241)->bids.empty());
    EXPECT_TRUE(sub.book(241)->asks.empty());

    ASSERT_NO_FATAL_FAILURE(p.fund_base(100, 77));
    core::PipelinedExchangeCore& engine = p.engine();
    engine.submit_client(gtc(241, 1, 100, core::OrderAction::ASK, 10, 2));
    ASSERT_TRUE(
        engine.await(engine.submit_client(gtc(241, 2, 101, core::OrderAction::BID, 10, 1))));
    ASSERT_TRUE(polled_until(sub, [&sub] {
        const client::Book* book = sub.book(241);
        return book != nullptr && book->trades == 1 && book->asks.contains(10)
               && book->asks.at(10).size == 1;
    })) << "the batches of the symbol added did not come";
    EXPECT_EQ(sub.book(241)->last_trade_price, 10);
    ASSERT_TRUE(polled_until(sub, [&sub] {
        const std::optional<wire::Statistics> statistics = sub.statistics(241);
        return statistics.has_value() && statistics->trades == 1;
    }));
    EXPECT_EQ(sub.statistics(241)->last, 10);
    EXPECT_EQ(sub.statistics(241)->volume, 1);
    ASSERT_TRUE(sub.replay_trades(241, 1));
    ASSERT_TRUE(polled_until(sub, [&sub] { return sub.replay_done(241).has_value(); }));
    EXPECT_EQ(sub.replay_done(241)->result, 0);
    ASSERT_EQ(sub.replayed(241).size(), 1U);
    EXPECT_EQ(sub.replayed(241)[0].price, 10);
    EXPECT_EQ(sub.replayed(241)[0].size, 1);
    EXPECT_EQ(sub.gaps(), 0U);

    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 2 of 2"), std::string::npos) << halted.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AReloadRefusedLeavesTheFeedWithoutTheSymbol) {
    AdminPrimary p{"node_feed_refused", reference()};
    p.c.feed_address = "127.0.0.1";
    p.c.feed_port = free_port();
    ASSERT_TRUE(p.start());
    std::string bad{kAddedSpot};
    bad += "\n[[symbol]]\nid = 242\nbase_currency = 11\nquote_currency = 15\nbase_scale = 100\n"
           "quote_scale = 10\ntaker_fee = 1\nmaker_fee = 2\n";
    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile} + bad);
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(reloaded.result, kFieldResult) << reloaded.text;
    EXPECT_NE(reloaded.text.find("nothing changed"), std::string::npos) << reloaded.text;

    std::string error;
    auto connection = client::Connection::open("127.0.0.1", p.feed_port(), error);
    ASSERT_NE(connection, nullptr) << error;
    client::Subscriber sub{std::move(connection)};
    ASSERT_TRUE(sub.subscribe(241, 5));
    ASSERT_TRUE(sub.subscribe(kSpot, 5));
    ASSERT_TRUE(polled_until(sub, [&sub] {
        const client::Book* book = sub.book(kSpot);
        return sub.rejected() == 1 && book != nullptr && book->whole;
    })) << "241 was served, or 240 was not";
    EXPECT_EQ(sub.book(241), nullptr);
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, TheFuturesDeskFollowsAContractAddedByReload) {
    AdminPrimary p{"node_desk_add", reference()};
    p.c.futures_mark_ms = 20;
    std::atomic<bool> settled{false};
    std::atomic<std::int64_t> settled_at{0};
    p.on_result = [&settled, &settled_at](const core::OrderCommand& cmd) {
        if (cmd.command == OrderCommandType::SETTLE_SYMBOL && cmd.symbol == 301) {
            settled_at.store(cmd.price);
            settled.store(true);
        }
    };
    ASSERT_TRUE(p.start());
    ASSERT_TRUE(p.logged("futures_desk", 0ms)) << "300 is a futures contract: the desk runs";
    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile}
                      + std::string{kAddedFutures});
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    ASSERT_EQ(reloaded.result, kTaken) << reloaded.text;
    const client::AdminAnswer marked =
        p.ask({.action = wire::AdminAction::SET_MARK_PRICE, .symbol = 301, .value = 1'000});
    ASSERT_EQ(marked.result, kTaken) << marked.text;
    ASSERT_TRUE(eventually([&settled] { return settled.load(); }))
        << "the desk never settled the contract added";
    EXPECT_EQ(settled_at.load(), 1'000) << "settled at the mark the desk saw";
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ADeskThatWatchedNothingStartsWithTheFirstContractAdded) {
    AdminPrimary p{"node_desk_start", spot_reference()};
    p.c.futures_mark_ms = 20;
    std::atomic<bool> settled{false};
    p.on_result = [&settled](const core::OrderCommand& cmd) {
        if (cmd.command == OrderCommandType::SETTLE_SYMBOL && cmd.symbol == 301) {
            settled.store(true);
        }
    };
    ASSERT_TRUE(p.start());
    EXPECT_FALSE(p.logged("futures_desk", 0ms)) << "no futures at the start: no desk running";
    p.write_reference(std::string{kSpotInFile} + std::string{kAddedFutures});
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    ASSERT_EQ(reloaded.result, kTaken) << reloaded.text;
    EXPECT_TRUE(p.logged("futures_desk")) << p.log_text();
    const client::AdminAnswer marked =
        p.ask({.action = wire::AdminAction::SET_MARK_PRICE, .symbol = 301, .value = 1'000});
    ASSERT_EQ(marked.result, kTaken) << marked.text;
    EXPECT_TRUE(eventually([&settled] { return settled.load(); }))
        << "the desk started does not look after the contract";
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ADeskThatWatchedNothingStaysIdleWhenASpotPairIsAdded) {
    AdminPrimary p{"node_desk_spot", spot_reference()};
    p.c.futures_mark_ms = 20;
    ASSERT_TRUE(p.start());
    p.write_reference(std::string{kSpotInFile} + std::string{kAddedSpot});
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    ASSERT_EQ(reloaded.result, kTaken) << reloaded.text;
    EXPECT_NE(reloaded.text.find("added 241"), std::string::npos) << reloaded.text;
    EXPECT_FALSE(p.logged("futures_desk", 200ms)) << p.log_text();
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, TheFeesOfASymbolAddedByReloadAreKnownFromItsFirstFill) {
    AdminPrimary p{"node_fee_add", reference()};
    p.c.gateway_address = "127.0.0.1";
    p.c.gateway_port = free_port();
    p.c.gateway_sessions = one_session_file(p.folder());
    ASSERT_TRUE(p.start());
    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile}
                      + std::string{kAddedSpot});
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    ASSERT_EQ(reloaded.result, kTaken) << reloaded.text;
    ASSERT_NO_FATAL_FAILURE(p.fund_base(101, 78));
    ASSERT_TRUE(p.engine().await(
        p.engine().submit_client(gtc(241, 1, 101, core::OrderAction::ASK, 10, 1))));

    std::string error;
    auto connection = client::Connection::open("127.0.0.1", p.gateway_port(), error);
    ASSERT_NE(connection, nullptr) << error;
    client::Session session{std::move(connection), 1, one_session_key()};
    ASSERT_TRUE(session.login(10s).accepted);
    session.place(wire::NewOrder{.cl_ord_id = 1,
                                 .symbol = 241,
                                 .side = wire::kBid,
                                 .type = wire::kGtc,
                                 .price = 10,
                                 .size = 1,
                                 .reserve_price = 10});
    std::optional<wire::Fill> fill;
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (!fill.has_value() && std::chrono::steady_clock::now() < deadline) {
        if (const auto frame = session.next(500ms)) {
            fill = wire::as<wire::Fill>(*frame);
        }
    }
    ASSERT_TRUE(fill.has_value()) << "no fill";
    EXPECT_EQ(fill->symbol, 241);
    EXPECT_EQ(fill->account, 100);
    EXPECT_EQ(fill->flags & wire::kFeeKnown, wire::kFeeKnown) << "the fill's fee is not known";
    EXPECT_EQ(fill->fee, 2) << "the taker's fee: 2 a lot";
    EXPECT_EQ(fill->fee_currency, 15);
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, HaltAllHaltsEverySymbolTradingOrInAnAuctionAndLogsWhatEachWas) {
    AdminPrimary p{"node_halt_all", statuses_reference()};
    ASSERT_TRUE(p.start());
    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 2 of 2"), std::string::npos) << halted.text;
    EXPECT_NE(halted.text.find("2 for resume-all to put back"), std::string::npos) << halted.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{240, core::SymbolStatus::HALTED},
                                                          {241, core::SymbolStatus::HALTED}}))
        << "each through the sequence, a SET_SYMBOL_STATUS a symbol";
    const std::string line = log_line(p.log_path(), "halt_all");
    ASSERT_FALSE(line.empty()) << p.log_text();
    EXPECT_NE(line.find("\"before\":\"240:TRADING 241:AUCTION\""), std::string::npos) << line;
    EXPECT_EQ(number_in(line, "halted"), 2) << line;
    EXPECT_EQ(number_in(line, "failed"), 0) << line;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, HaltAllFindsTheStatusAStatusChangeTheCoreRefusedLeftAsItWas) {
    AdminPrimary p{"node_halt_refused", statuses_reference()};
    ASSERT_TRUE(p.start());
    const client::AdminAnswer resumed =
        p.ask({.action = wire::AdminAction::RESUME_SYMBOL, .symbol = 244});
    EXPECT_NE(resumed.result, kTaken) << resumed.text;
    ASSERT_TRUE(p.settle());
    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 2 of 2"), std::string::npos) << halted.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, HaltAllFindsASettledContractClosed) {
    AdminPrimary p{"node_halt_settled", reference()};
    ASSERT_TRUE(p.start());
    const client::AdminAnswer settled =
        p.ask({.action = wire::AdminAction::SETTLE_SYMBOL, .symbol = kFutures, .value = 1'000});
    ASSERT_EQ(settled.result, kTaken) << settled.text;
    ASSERT_TRUE(p.settle());
    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 1 of 1"), std::string::npos) << halted.text;
    const std::string line = log_line(p.log_path(), "halt_all");
    EXPECT_NE(line.find("\"before\":\"240:TRADING\""), std::string::npos) << p.log_text();
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, HaltAllFindsTheStatusAVolatilityHaltsAuctionEndedIn) {
    AdminPrimary p{"node_halt_after_auction", reference()};
    p.c.tick_ms = 20;
    std::atomic<bool> ended{false};
    p.on_result = [&ended](const core::OrderCommand& cmd) {
        if (cmd.command == OrderCommandType::TIME_TICK && cmd.symbol == kSpot
            && cmd.matcher_event != core::kNoEvent) {
            ended.store(true);
        }
    };
    ASSERT_TRUE(p.start());
    ASSERT_NO_FATAL_FAILURE(p.fund_base(100, 77));
    core::PipelinedExchangeCore& engine = p.engine();
    engine.submit_client(gtc(kSpot, 1, 100, core::OrderAction::ASK, 10, 1));
    ASSERT_TRUE(
        engine.await(engine.submit_client(gtc(kSpot, 2, 101, core::OrderAction::BID, 10, 1))))
        << "a trade at 10, the halt's reference";
    const client::AdminAnswer band = p.ask({.action = wire::AdminAction::VOLATILITY_HALT,
                                            .symbol = kSpot,
                                            .value = 1'000,
                                            .transaction = 2});
    ASSERT_EQ(band.result, kTaken) << band.text;
    engine.submit_client(gtc(kSpot, 3, 100, core::OrderAction::ASK, 20, 1));
    ASSERT_TRUE(
        engine.await(engine.submit_client(gtc(kSpot, 4, 101, core::OrderAction::BID, 20, 1))))
        << "the bid would print at 20, beyond the band: an auction instead";
    const client::AdminAnswer auction =
        p.ask({.action = wire::AdminAction::AUCTION_START, .symbol = kSpot});
    ASSERT_EQ(auction.result, kTaken) << auction.text;
    ASSERT_FALSE(ended.load()) << "the auction ended before the operator set it: a longer one";
    ASSERT_TRUE(eventually([&ended] { return ended.load(); })) << "the auction never ended";
    ASSERT_TRUE(p.settle());

    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    const std::string line = log_line(p.log_path(), "halt_all");
    EXPECT_NE(line.find("\"before\":\"240:TRADING\""), std::string::npos) << p.log_text();
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, HaltAllLeavesHaltedClosedAndDelistedSymbolsAndASecondKeepsWhatTheFirstFound) {
    AdminPrimary p{"node_halt_twice", statuses_reference()};
    ASSERT_TRUE(p.start());
    ASSERT_EQ(p.ask({.action = wire::AdminAction::HALT_ALL}).result, kTaken);
    ASSERT_TRUE(p.settle());
    for (const StatusSet& set : p.statuses.taken()) {
        EXPECT_TRUE(set.first == 240 || set.first == 241)
            << "symbol " << set.first << " was neither trading nor in an auction";
    }
    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_NE(again.text.find("halted 0 of 0"), std::string::npos) << again.text;
    EXPECT_NE(again.text.find("2 for resume-all to put back"), std::string::npos) << again.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken().size(), 2U);
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(resumed.result, kTaken) << resumed.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{240, core::SymbolStatus::HALTED},
                                                          {241, core::SymbolStatus::HALTED},
                                                          {240, core::SymbolStatus::TRADING},
                                                          {241, core::SymbolStatus::AUCTION}}))
        << "back to what the first halt-all found, not to HALTED";
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ResumeAllPutsEachSymbolBackToTheStatusItHadAndThenHoldsNothing) {
    AdminPrimary p{"node_resume_all", statuses_reference()};
    ASSERT_TRUE(p.start());
    ASSERT_EQ(p.ask({.action = wire::AdminAction::HALT_ALL}).result, kTaken);
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(resumed.result, kTaken) << resumed.text;
    EXPECT_NE(resumed.text.find("resumed 2 of 2"), std::string::npos) << resumed.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{240, core::SymbolStatus::HALTED},
                                                          {241, core::SymbolStatus::HALTED},
                                                          {240, core::SymbolStatus::TRADING},
                                                          {241, core::SymbolStatus::AUCTION}}));
    const std::string line = log_line(p.log_path(), "resume_all");
    ASSERT_FALSE(line.empty()) << p.log_text();
    EXPECT_EQ(number_in(line, "resumed"), 2) << line;
    EXPECT_EQ(number_in(line, "left"), 0) << line;
    EXPECT_EQ(number_in(line, "failed"), 0) << line;
    const client::AdminAnswer twice = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(twice.result, kFieldResult) << twice.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken().size(), 4U);
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ResumeAllLeavesASymbolSetOtherwiseSinceTheHaltAndNamesIt) {
    AdminPrimary p{"node_resume_left", statuses_reference()};
    ASSERT_TRUE(p.start());
    ASSERT_EQ(p.ask({.action = wire::AdminAction::HALT_ALL}).result, kTaken);
    const client::AdminAnswer delisted =
        p.ask({.action = wire::AdminAction::DELIST_SYMBOL, .symbol = kSpot});
    ASSERT_EQ(delisted.result, kTaken) << delisted.text;
    ASSERT_TRUE(p.settle());
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(resumed.result, kTaken) << resumed.text;
    EXPECT_NE(resumed.text.find("resumed 1 of 2"), std::string::npos) << resumed.text;
    EXPECT_NE(resumed.text.find("symbol 240: DELISTED since halt-all, left as it is"),
              std::string::npos)
        << resumed.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{240, core::SymbolStatus::HALTED},
                                                          {241, core::SymbolStatus::HALTED},
                                                          {240, core::SymbolStatus::DELISTED},
                                                          {241, core::SymbolStatus::AUCTION}}));
    const std::string line = log_line(p.log_path(), "resume_all");
    EXPECT_EQ(number_in(line, "left"), 1) << line;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ResumeAllPutsATradingSymbolWhoseBookIsCrossedInAnAuction) {
    AdminPrimary p{"node_resume_crossed", reference()};
    ASSERT_TRUE(p.start());
    ASSERT_NO_FATAL_FAILURE(p.fund_base(100, 77));
    core::PipelinedExchangeCore& engine = p.engine();
    engine.submit_client(gtc(kSpot, 1, 100, core::OrderAction::ASK, 10, 1));
    ASSERT_TRUE(
        engine.await(engine.submit_client(gtc(kSpot, 2, 101, core::OrderAction::BID, 10, 1))))
        << "a trade at 10, the halt's reference";
    const client::AdminAnswer band = p.ask({.action = wire::AdminAction::VOLATILITY_HALT,
                                            .symbol = kSpot,
                                            .value = 1'000,
                                            .transaction = 600});
    ASSERT_EQ(band.result, kTaken) << band.text;
    engine.submit_client(gtc(kSpot, 3, 100, core::OrderAction::ASK, 20, 1));
    ASSERT_TRUE(
        engine.await(engine.submit_client(gtc(kSpot, 4, 101, core::OrderAction::BID, 20, 1))))
        << "the bid would print at 20, beyond the band: an auction instead, the bid resting";

    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 1 of 1"), std::string::npos) << halted.text;
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(resumed.result, kTaken) << resumed.text;
    EXPECT_NE(resumed.text.find("symbol 240: its book is crossed, put in AUCTION: uncross it"),
              std::string::npos)
        << resumed.text;
    EXPECT_NE(resumed.text.find("resumed 1 of 1"), std::string::npos) << resumed.text;
    ASSERT_TRUE(p.settle());
    const std::vector<StatusSet> taken = p.statuses.taken();
    ASSERT_FALSE(taken.empty());
    EXPECT_EQ(taken.back(), (StatusSet{kSpot, core::SymbolStatus::AUCTION}));
    EXPECT_EQ(std::ranges::count(taken, StatusSet{kSpot, core::SymbolStatus::TRADING}), 0)
        << "a crossed book was put back to TRADING";
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ResumeAllWithoutAHaltAllInForceIsRefusedAndSendsNothing) {
    AdminPrimary p{"node_resume_none", statuses_reference()};
    ASSERT_TRUE(p.start());
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(resumed.result, kFieldResult) << resumed.text;
    EXPECT_NE(resumed.text.find("no halt-all in force"), std::string::npos) << resumed.text;
    ASSERT_EQ(p.ask({.action = wire::AdminAction::HALT_SYMBOL, .symbol = kSpot}).result, kTaken);
    EXPECT_EQ(p.ask({.action = wire::AdminAction::RESUME_ALL}).result, kFieldResult);
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{kSpot, core::SymbolStatus::HALTED}}));
    EXPECT_EQ(p.stop(), kExitStopped);
}

struct Releases {
    std::atomic<bool>& flag;
    ~Releases() { flag.store(true); }
};

TEST(PrimaryNode, AnAdminRequestNotAnsweredInTimeIsAcceptedWithItsSequenceAndATicket) {
    // The results stage is held past the channel's fixed 10 s: ACCEPTED, then AWAIT_RESULT.
    constexpr std::int64_t kHeld = 7'777;
    std::atomic<bool> held{false};
    std::atomic<bool> release{false};
    AdminPrimary p{"node_admin_late", reference()};
    p.on_result = [&held, &release](const core::OrderCommand& cmd) {
        if (cmd.command != OrderCommandType::CANCEL_ORDER || cmd.order_id != kHeld) {
            return;
        }
        held.store(true);
        const auto limit = std::chrono::steady_clock::now() + 60s;
        while (!release.load() && std::chrono::steady_clock::now() < limit) {
            std::this_thread::sleep_for(1ms);
        }
    };
    ASSERT_TRUE(p.start());
    const Releases releases{release};

    core::OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.symbol = kSpot;
    cancel.uid = 101;
    cancel.order_id = kHeld;
    const std::int64_t held_at = p.engine().submit_client(cancel);
    ASSERT_GE(held_at, 0);
    ASSERT_TRUE(eventually([&held] { return held.load(); }));

    const wire::AdminRequest deposit{.action = wire::AdminAction::ADJUST_BALANCE,
                                     .uid = 101,
                                     .value = 5,
                                     .transaction = 31,
                                     .currency = 15};
    const client::AdminAnswer accepted = p.ask(deposit);
    release.store(true);
    ASSERT_EQ(accepted.result, kAcceptedResult) << accepted.text;
    EXPECT_NE(accepted.text.find("not answered within 10 s"), std::string::npos) << accepted.text;
    const std::size_t sequence_at = accepted.text.find("sequence ");
    const std::size_t ticket_at = accepted.text.find(" ticket ");
    ASSERT_NE(sequence_at, std::string::npos) << accepted.text;
    ASSERT_NE(ticket_at, std::string::npos) << accepted.text;
    EXPECT_GT(std::stoll(accepted.text.substr(sequence_at + 9)), held_at)
        << "the command's own sequence, behind the held one";
    const std::int64_t ticket = std::stoll(accepted.text.substr(ticket_at + 8));
    EXPECT_LT(ticket, 0) << "the channel's own numbers";

    const client::AdminAnswer result =
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, kTaken) << result.text;
    const auto report = p.engine().single_user_report(101);
    ASSERT_TRUE(report.has_value());
    EXPECT_EQ(report->balances.at(15), 1'005) << "applied once";
    EXPECT_EQ(p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket}).result,
              kFieldResult)
        << "a ticket answered is gone";

    const client::AdminAnswer again = p.ask(deposit);
    EXPECT_EQ(
        again.result,
        static_cast<std::int32_t>(
            core::CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME))
        << again.text;
    EXPECT_EQ(again.text.find("ticket"), std::string::npos) << again.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

/// Its state is shared with the results stage's thread, which may outlive this object.
class ResultsHold {
public:
    using At = std::function<bool(const core::OrderCommand&)>;
    using Observe = std::function<void(const core::OrderCommand&)>;

    static constexpr std::int64_t kHeldOrder = 7'778;

    explicit ResultsHold(AdminPrimary& p, At at = {}, Observe observe = {})
        : state_{std::make_shared<State>()} {
        state_->at = std::move(at);
        state_->observe = std::move(observe);
        p.on_result = [state = state_](const core::OrderCommand& cmd) {
            if (state->observe) {
                state->observe(cmd);
            }
            if (!state->armed.load()) {
                return;
            }
            const bool held_cancel =
                cmd.command == OrderCommandType::CANCEL_ORDER && cmd.order_id == kHeldOrder;
            if (!held_cancel && !(state->at && state->at(cmd))) {
                return;
            }
            state->held.store(true);
            const auto limit = std::chrono::steady_clock::now() + 60s;
            while (state->armed.load() && std::chrono::steady_clock::now() < limit) {
                std::this_thread::sleep_for(1ms);
            }
        };
    }
    ~ResultsHold() { let_go(); }
    ResultsHold(const ResultsHold&) = delete;
    ResultsHold& operator=(const ResultsHold&) = delete;

    void arm() {
        state_->held.store(false);
        state_->armed.store(true);
    }
    [[nodiscard]] std::int64_t hold(core::PipelinedExchangeCore& engine) {
        arm();
        core::OrderCommand cancel{};
        cancel.command = OrderCommandType::CANCEL_ORDER;
        cancel.symbol = kSpot;
        cancel.uid = 101;
        cancel.order_id = kHeldOrder;
        const std::int64_t sequence = engine.submit_client(cancel);
        EXPECT_GE(sequence, 0);
        EXPECT_TRUE(stopped());
        return sequence;
    }
    [[nodiscard]] bool stopped() const {
        return eventually([state = state_] { return state->held.load(); });
    }
    void let_go() { state_->armed.store(false); }

private:
    struct State {
        std::atomic<bool> armed{false};
        std::atomic<bool> held{false};
        At at;
        Observe observe;
    };
    std::shared_ptr<State> state_;
};

std::int64_t ticket_in(const std::string& text) {
    const std::size_t at = text.find(" ticket ");
    return at == std::string::npos ? 0 : std::stoll(text.substr(at + 8));
}

std::size_t transfer_frames(std::string_view symbols_in_file) {
    const config::LoadedReference file = config::parse_reference(symbols_in_file);
    EXPECT_TRUE(file.ok());
    core::AddSymbolsCommand add;
    for (const config::ReferenceSymbol& symbol : file.data.symbols) {
        add.symbols.push_back(symbol.spec);
    }
    return core::split_into_frames(core::pack_payload(core::serialize(add))).size();
}

std::vector<std::int64_t> open_orders(core::PipelinedExchangeCore& engine, std::int64_t uid) {
    std::vector<std::int64_t> ids;
    const std::optional<core::SingleUserReport> report = engine.single_user_report(uid);
    EXPECT_TRUE(report.has_value());
    if (report.has_value()) {
        for (const auto& [symbol, orders] : report->orders) {
            for (const core::Order& order : orders) {
                ids.push_back(order.order_id);
            }
        }
    }
    std::ranges::sort(ids);
    return ids;
}

TEST(PrimaryNode, AnOrderSequencedBetweenAKillsCommandsDoesNotRest) {
    config::ReferenceData data = reference();
    data.account_classes.push_back(config::ReferenceAccountClass{.id = 4, .mode = "CANCEL_ONLY"});
    // Declared before the node: the results stage writes them until it stops.
    std::mutex mutex;
    std::map<std::int64_t, core::CommandResultCode> placed;
    AdminPrimary p{"node_kill_race", data};
    ResultsHold hold{p, {}, [&mutex, &placed](const core::OrderCommand& cmd) {
                         if (cmd.command == OrderCommandType::PLACE_ORDER) {
                             const std::lock_guard lock{mutex};
                             placed[cmd.order_id] = cmd.result_code;
                         }
                     }};
    ASSERT_TRUE(p.start());
    core::PipelinedExchangeCore& engine = p.engine();
    static_cast<void>(hold.hold(engine));

    const std::vector<core::OrderCommand> kill = AdminServer::commands_of(
        wire::AdminRequest{.action = wire::AdminAction::KILL, .uid = 101, .value = 4}, 1);
    ASSERT_EQ(kill.size(), 2U);
    ASSERT_EQ(kill[0].command, OrderCommandType::SET_ACCOUNT_CLASS);
    engine.submit_client(gtc(kSpot, 11, 101, core::OrderAction::BID, 5, 1));
    engine.submit_service(kill[0]);
    engine.submit_client(gtc(kSpot, 12, 101, core::OrderAction::BID, 5, 1));
    engine.submit_service(kill[1]);

    core::OrderCommand cancel = kill[1];
    cancel.uid = 102;
    core::OrderCommand to_class = kill[0];
    to_class.uid = 102;
    engine.submit_client(gtc(kSpot, 21, 102, core::OrderAction::BID, 5, 1));
    engine.submit_service(cancel);
    engine.submit_client(gtc(kSpot, 22, 102, core::OrderAction::BID, 5, 1));
    const std::int64_t last = engine.submit_service(to_class);
    ASSERT_GE(last, 0);

    hold.let_go();
    ASSERT_TRUE(engine.await(last));
    ASSERT_TRUE(p.settle());
    {
        const std::lock_guard lock{mutex};
        ASSERT_TRUE(placed.contains(12));
        EXPECT_EQ(placed.at(12), core::CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY)
            << "an order after the class change is refused";
    }
    EXPECT_TRUE(open_orders(engine, 101).empty()) << "nothing of the killed account rests";
    EXPECT_EQ(open_orders(engine, 102), std::vector<std::int64_t>{22})
        << "cancelled first, the order sequenced before the class change rests";
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AnIdlePrimaryIsLiveWhileItsR2WaitsForTheNextGroupAndAHeldStageIsNot) {
    AdminPrimary p{"node_idle_live", reference()};
    p.c.stall_s = 1;
    p.c.tick_ms = 0;
    p.c.futures_mark_ms = 0;
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    core::PipelinedExchangeCore& engine = p.engine();
    ASSERT_TRUE(
        engine.await(engine.submit_client(gtc(kSpot, 1, 101, core::OrderAction::BID, 5, 1))));
    const std::int64_t claimed = engine.claimed();
    std::this_thread::sleep_for(3s);
    const core::PipelinedExchangeCore::StagePositions positions = engine.stage_positions();
    ASSERT_EQ(positions.claimed, claimed) << "not idle, so this is not the case under test";
    ASSERT_TRUE(std::ranges::any_of(positions.settle, [&](std::int64_t at) {
        return at < positions.claimed;
    })) << "R2 settled the group, so this is not the case under test";
    EXPECT_EQ(p.liveness(), "") << p.log_text();
    EXPECT_FALSE(p.logged("stage_stalled", 0ms)) << p.log_text();

    static_cast<void>(hold.hold(engine));
    ASSERT_TRUE(p.logged("stage_stalled", 10s)) << p.log_text();
    EXPECT_NE(p.log_text().find(R"("event":"stage_stalled","stage":"results")"), std::string::npos)
        << p.log_text();
    EXPECT_NE(p.liveness().find("stage results holds work"), std::string::npos) << p.liveness();
    hold.let_go();
    ASSERT_TRUE(p.logged("stage_moving")) << p.log_text();
    EXPECT_EQ(p.liveness(), "") << p.log_text();
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AReloadNotAnsweredInTimeIsAcceptedWithATicket) {
    AdminPrimary p{"node_reload_late", reference()};
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    std::string spot{kSpotInFile};
    spot += "halt_bps = 150\nhalt_auction_s = 30\nhalt_reference_s = 60\n";
    p.write_reference(spot + std::string{kFuturesInFile});

    const std::int64_t held_at = hold.hold(p.engine());
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    hold.let_go();
    ASSERT_EQ(reloaded.result, kAcceptedResult) << reloaded.text;
    EXPECT_NE(reloaded.text.find("halts changed 240"), std::string::npos) << reloaded.text;
    EXPECT_NE(reloaded.text.find("stopped at command 1 of 1, not answered within 10 s: sequence "),
              std::string::npos)
        << reloaded.text;
    const std::size_t sequence_at = reloaded.text.find("sequence ");
    ASSERT_NE(sequence_at, std::string::npos);
    EXPECT_GT(std::stoll(reloaded.text.substr(sequence_at + 9)), held_at) << reloaded.text;
    const std::int64_t ticket = ticket_in(reloaded.text);
    ASSERT_LT(ticket, 0) << reloaded.text;
    EXPECT_NE(reloaded.text.find("await-result value=" + std::to_string(ticket)), std::string::npos)
        << reloaded.text;
    EXPECT_EQ(reloaded.text.find("NOT_SERVING"), std::string::npos) << reloaded.text;
    EXPECT_NE(log_line(p.log_path(), "reference_reloaded").find("ACCEPTED"), std::string::npos)
        << p.log_text();

    const client::AdminAnswer result =
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, kTaken) << result.text;

    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_EQ(again.text.find("ticket"), std::string::npos) << again.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AReloadCutBeforeItsTransfersLastFrameIsNotServingAndAddsNothing) {
    std::string added;
    for (const int id : {241, 242, 243, 244}) {
        std::string symbol{kAddedSpot};
        symbol.replace(symbol.find("id = 241"), 8, "id = " + std::to_string(id));
        added += symbol;
    }
    ASSERT_GE(transfer_frames(added), 2U) << "a transfer of one frame has no frame before its last";
    AdminPrimary p{"node_reload_cut", reference()};
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile} + added);

    static_cast<void>(hold.hold(p.engine()));
    const client::AdminAnswer cut = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    hold.let_go();
    EXPECT_EQ(cut.result, static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING)) << cut.text;
    EXPECT_NE(cut.text.find("stopped at command 1 of "), std::string::npos) << cut.text;
    EXPECT_NE(cut.text.find("so the transfer applies nothing"), std::string::npos) << cut.text;
    EXPECT_EQ(ticket_in(cut.text), 0) << "no ticket for a command that applies nothing";
    ASSERT_TRUE(p.settle());

    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_NE(again.text.find("added 241 242 243 244"), std::string::npos) << again.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AReloadWhoseLastFrameIsAnsweredLateStillAddsItsSymbol) {
    const std::size_t frames = transfer_frames(kAddedSpot);
    ASSERT_GE(frames, 1U);
    auto seen = std::make_shared<std::atomic<std::size_t>>(0);
    AdminPrimary p{"node_reload_last_late", reference()};
    ResultsHold hold{p, [frames, seen](const core::OrderCommand& cmd) {
                         return frames > 1 && cmd.command == OrderCommandType::BINARY_DATA_COMMAND
                                && seen->fetch_add(1) + 1 == frames - 1;
                     }};
    ASSERT_TRUE(p.start());
    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile}
                      + std::string{kAddedSpot});

    if (frames == 1) {
        static_cast<void>(hold.hold(p.engine()));
    } else {
        hold.arm();
    }
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_TRUE(hold.stopped());
    hold.let_go();
    ASSERT_EQ(reloaded.result, kAcceptedResult) << reloaded.text;
    EXPECT_NE(reloaded.text.find("stopped at command " + std::to_string(frames) + " of "),
              std::string::npos)
        << reloaded.text;
    EXPECT_NE(reloaded.text.find("if the symbols' transfer applies"), std::string::npos)
        << reloaded.text;
    const std::int64_t ticket = ticket_in(reloaded.text);
    ASSERT_LT(ticket, 0) << reloaded.text;
    const client::AdminAnswer result =
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, kTaken) << result.text;
    ASSERT_TRUE(p.settle());

    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_NE(again.text.find("added none"), std::string::npos) << again.text;
    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 2 of 2"), std::string::npos) << halted.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ASymbolAddedByAReloadAnsweredLateIsTickedAndAContractStartsTheDesk) {
    const std::string added = std::string{kAddedSpot} + std::string{kAddedFutures};
    const std::size_t frames = transfer_frames(added);
    ASSERT_GE(frames, 1U);
    auto seen = std::make_shared<std::atomic<std::size_t>>(0);
    auto ticked = std::make_shared<std::atomic<bool>>(false);
    auto settled = std::make_shared<std::atomic<bool>>(false);
    AdminPrimary p{"node_reload_late_ticks", spot_reference()};
    p.c.tick_ms = 50;
    p.c.futures_mark_ms = 20;
    ResultsHold hold{p,
                     [frames, seen](const core::OrderCommand& cmd) {
                         return frames > 1 && cmd.command == OrderCommandType::BINARY_DATA_COMMAND
                                && seen->fetch_add(1) + 1 == frames - 1;
                     },
                     [ticked, settled](const core::OrderCommand& cmd) {
                         if (cmd.command == OrderCommandType::TIME_TICK && cmd.symbol == 241) {
                             ticked->store(true);
                         }
                         if (cmd.command == OrderCommandType::SETTLE_SYMBOL && cmd.symbol == 301) {
                             settled->store(true);
                         }
                     }};
    ASSERT_TRUE(p.start());
    EXPECT_FALSE(p.logged("futures_desk", 0ms)) << "no futures at the start: no desk running";
    p.write_reference(std::string{kSpotInFile} + added);

    if (frames == 1) {
        static_cast<void>(hold.hold(p.engine()));
    } else {
        hold.arm();
    }
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_TRUE(hold.stopped());
    hold.let_go();
    ASSERT_EQ(reloaded.result, kAcceptedResult) << reloaded.text;
    EXPECT_NE(reloaded.text.find("the clock and the futures desk take its symbols"),
              std::string::npos)
        << reloaded.text;
    const std::int64_t ticket = ticket_in(reloaded.text);
    ASSERT_LT(ticket, 0) << reloaded.text;
    const client::AdminAnswer result =
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, kTaken) << result.text;

    EXPECT_TRUE(eventually([ticked] { return ticked->load(); }))
        << "the clock does not tick the spot pair a late transfer added";
    EXPECT_TRUE(p.logged("futures_desk")) << p.log_text();
    const client::AdminAnswer marked =
        p.ask({.action = wire::AdminAction::SET_MARK_PRICE, .symbol = 301, .value = 1'000});
    ASSERT_EQ(marked.result, kTaken) << marked.text;
    EXPECT_TRUE(eventually([settled] { return settled->load(); }))
        << "the desk does not look after the contract a late transfer added";
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, TheSymbolsOfAReloadRefusedAreNeitherTickedNorWatched) {
    auto spot_ticks = std::make_shared<std::atomic<std::int64_t>>(0);
    auto added_ticked = std::make_shared<std::atomic<bool>>(false);
    AdminPrimary p{"node_reload_refused_ticks", spot_reference()};
    p.c.tick_ms = 20;
    p.c.futures_mark_ms = 20;
    p.on_result = [spot_ticks, added_ticked](const core::OrderCommand& cmd) {
        if (cmd.command != OrderCommandType::TIME_TICK) {
            return;
        }
        if (cmd.symbol == kSpot) {
            spot_ticks->fetch_add(1);
        } else if (cmd.symbol == 241 || cmd.symbol == 301) {
            added_ticked->store(true);
        }
    };
    ASSERT_TRUE(p.start());
    std::string bad = std::string{kAddedSpot} + std::string{kAddedFutures};
    bad += "\n[[symbol]]\nid = 242\nbase_currency = 11\nquote_currency = 15\nbase_scale = 100\n"
           "quote_scale = 10\ntaker_fee = 1\nmaker_fee = 2\n";
    p.write_reference(std::string{kSpotInFile} + bad);
    const client::AdminAnswer reloaded = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(reloaded.result, kFieldResult) << reloaded.text;
    EXPECT_NE(reloaded.text.find("nothing changed"), std::string::npos) << reloaded.text;
    const std::int64_t at_reload = spot_ticks->load();
    ASSERT_TRUE(eventually([spot_ticks, at_reload] {
        return spot_ticks->load() >= at_reload + 10;
    })) << "the clock does not tick 240";
    EXPECT_FALSE(added_ticked->load()) << "a symbol of a reload refused is ticked";
    EXPECT_FALSE(p.logged("futures_desk", 0ms)) << p.log_text();
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, ASecondReloadWhileTheFirstsTransferIsInFlightIsRefusedBusy) {
    std::string added;
    for (const int id : {241, 242, 243, 244}) {
        std::string symbol{kAddedSpot};
        symbol.replace(symbol.find("id = 241"), 8, "id = " + std::to_string(id));
        added += symbol;
    }
    const std::size_t frames = transfer_frames(added);
    ASSERT_GE(frames, 2U) << "the stage is held at the frame before the last";
    auto seen = std::make_shared<std::atomic<std::size_t>>(0);
    AdminPrimary p{"node_reload_busy", reference()};
    ResultsHold hold{p, [frames, seen](const core::OrderCommand& cmd) {
                         return cmd.command == OrderCommandType::BINARY_DATA_COMMAND
                                && seen->fetch_add(1) + 1 == frames - 1;
                     }};
    ASSERT_TRUE(p.start());
    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile});
    const client::AdminAnswer idle = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(idle.result, kTaken) << idle.text;

    p.write_reference(std::string{kSpotInFile} + std::string{kFuturesInFile} + added);
    hold.arm();
    const client::AdminAnswer first = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_TRUE(hold.stopped());
    ASSERT_EQ(first.result, kAcceptedResult) << first.text;
    const client::AdminAnswer second = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    hold.let_go();
    EXPECT_EQ(second.result, static_cast<std::int32_t>(wire::GatewayResult::BUSY)) << second.text;
    EXPECT_EQ(second.text.rfind("busy: the symbols' transfer of an earlier reload-reference", 0),
              0U)
        << second.text;
    const std::int64_t ticket = ticket_in(first.text);
    ASSERT_LT(ticket, 0) << first.text;
    const client::AdminAnswer result =
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, kTaken) << result.text;
    ASSERT_TRUE(p.settle());

    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::RELOAD_REFERENCE});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_NE(again.text.find("added none"), std::string::npos) << again.text;
    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(halted.result, kTaken) << halted.text;
    EXPECT_NE(halted.text.find("halted 5 of 5"), std::string::npos) << halted.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, TheStateHashReadsAStopSnapshotUnderOlderRulesOnlyWhenTheyAreAccepted) {
    oeme::test::TempFolder folder{"node_state_hash_rules"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.admin = true;
    c.snapshot_keep = 0;
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving"));
        std::string error;
        const auto snapshot = client::ask_admin(
            c.journal_dir + "/admin.sock",
            wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT}, {}, 10s, error);
        ASSERT_TRUE(snapshot.has_value()) << error;
        const auto added = client::ask_admin(
            c.journal_dir + "/admin.sock",
            wire::AdminRequest{.action = wire::AdminAction::ADD_ACCOUNT, .uid = 9'000}, {}, 10s,
            error);
        ASSERT_TRUE(added.has_value()) << error;
        EXPECT_EQ(added->result, 100);
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    const FolderState was = folder_state(c);
    ASSERT_TRUE(was.error.empty()) << was.error;

    config::NodeConfig other = c;
    other.core.matching.self_trade_prevention = core::SelfTradePrevention::CANCEL_BOTH;
    EXPECT_NE(folder_state(other).error.find("taken under other rules"), std::string::npos)
        << "read without node.accept_rules";
    other.accept_rules = hex16(core::config_fingerprint(other.core));
    EXPECT_NE(folder_state(other).error.find("taken under other rules"), std::string::npos)
        << "read under rules node.accept_rules does not name";
    other.accept_rules = hex16(core::config_fingerprint(c.core));
    const FolderState accepted = folder_state(other);
    ASSERT_TRUE(accepted.error.empty()) << accepted.error;
    EXPECT_EQ(accepted.role, "PRIMARY");
    EXPECT_EQ(accepted.epoch, 1U);
    EXPECT_EQ(accepted.sequence, was.sequence);
    EXPECT_EQ(accepted.hash, was.hash) << "the same state; the rules are not part of it";

    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    ASSERT_GE(ids.size(), 2U);
    std::ranges::sort(ids);
    ASSERT_TRUE(store.drop_snapshot(ids.back()));
    EXPECT_NE(folder_state(other).error.find("taken under other rules"), std::string::npos)
        << "read with a journal after the snapshot";
}

TEST(PrimaryNode, AHaltAllNotAnsweredInTimeIsAcceptedAndNamesTheSymbolsNotSent) {
    AdminPrimary p{"node_halt_all_late", statuses_reference()};
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    static_cast<void>(hold.hold(p.engine()));
    const client::AdminAnswer halted = p.ask({.action = wire::AdminAction::HALT_ALL});
    hold.let_go();
    ASSERT_EQ(halted.result, kAcceptedResult) << halted.text;
    EXPECT_NE(halted.text.find("symbol 240: ACCEPTED, not answered within 10 s: sequence "),
              std::string::npos)
        << halted.text;
    EXPECT_NE(halted.text.find("not sent, the run stopped there: 241\n"), std::string::npos)
        << halted.text;
    EXPECT_NE(halted.text.find("halted 0 of 2"), std::string::npos) << halted.text;
    EXPECT_EQ(halted.text.find("not halted"), std::string::npos) << halted.text;
    const std::int64_t ticket = ticket_in(halted.text);
    ASSERT_LT(ticket, 0) << halted.text;
    const client::AdminAnswer result =
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, kTaken) << result.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{240, core::SymbolStatus::HALTED}}))
        << "the symbol not reached was not touched";

    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::HALT_ALL});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_NE(again.text.find("halted 1 of 1"), std::string::npos) << again.text;
    EXPECT_NE(again.text.find("2 for resume-all to put back"), std::string::npos) << again.text;
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(resumed.result, kTaken) << resumed.text;
    EXPECT_NE(resumed.text.find("resumed 2 of 2"), std::string::npos) << resumed.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AResumeAllNotAnsweredInTimeKeepsWhatItDidNotReach) {
    AdminPrimary p{"node_resume_all_late", statuses_reference()};
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    ASSERT_EQ(p.ask({.action = wire::AdminAction::HALT_ALL}).result, kTaken);
    ASSERT_TRUE(p.settle());

    static_cast<void>(hold.hold(p.engine()));
    const client::AdminAnswer resumed = p.ask({.action = wire::AdminAction::RESUME_ALL});
    hold.let_go();
    ASSERT_EQ(resumed.result, kAcceptedResult) << resumed.text;
    EXPECT_NE(resumed.text.find("symbol 240: ACCEPTED, not answered within 10 s: sequence "),
              std::string::npos)
        << resumed.text;
    EXPECT_NE(resumed.text.find("not sent, the run stopped there: 241\n"), std::string::npos)
        << resumed.text;
    EXPECT_NE(resumed.text.find("resumed 0 of 2"), std::string::npos) << resumed.text;
    const std::int64_t ticket = ticket_in(resumed.text);
    ASSERT_LT(ticket, 0) << resumed.text;
    EXPECT_EQ(
        p.ask({.action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000})
            .result,
        kTaken);
    ASSERT_TRUE(p.settle());

    const client::AdminAnswer again = p.ask({.action = wire::AdminAction::RESUME_ALL});
    EXPECT_EQ(again.result, kTaken) << again.text;
    EXPECT_NE(again.text.find("resumed 1 of 2"), std::string::npos) << again.text;
    EXPECT_NE(again.text.find("symbol 240: TRADING since halt-all, left as it is"),
              std::string::npos)
        << again.text;
    ASSERT_TRUE(p.settle());
    EXPECT_EQ(p.statuses.taken(), (std::vector<StatusSet>{{240, core::SymbolStatus::HALTED},
                                                          {241, core::SymbolStatus::HALTED},
                                                          {240, core::SymbolStatus::TRADING},
                                                          {241, core::SymbolStatus::AUCTION}}));
    EXPECT_EQ(p.ask({.action = wire::AdminAction::RESUME_ALL}).result, kFieldResult);
    EXPECT_EQ(p.stop(), kExitStopped);
}

/// Frames: a 16-byte header whose second big-endian word is the payload's length, then payload.
std::vector<std::size_t> frame_starts(std::span<const std::byte> bytes) {
    std::vector<std::size_t> starts;
    std::size_t at = 0;
    while (at + core::kFrameHeaderBytes <= bytes.size()) {
        starts.push_back(at);
        std::size_t length = 0;
        for (std::size_t i = 4; i < 8; ++i) {
            length = (length << 8) | std::to_integer<std::size_t>(bytes[at + i]);
        }
        at += core::kFrameHeaderBytes + length;
    }
    return starts;
}

std::vector<std::byte> file_bytes(const std::filesystem::path& file) {
    std::ifstream in{file, std::ios::binary};
    const std::string text{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
    std::vector<std::byte> bytes(text.size());
    if (!text.empty()) {
        std::memcpy(bytes.data(), text.data(), text.size());
    }
    return bytes;
}

void write_file_bytes(const std::filesystem::path& file, std::span<const std::byte> bytes) {
    std::ofstream out{file, std::ios::binary | std::ios::trunc};
    out.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
}

std::vector<std::byte> journal_frame(std::int64_t first, std::int64_t count) {
    core::JournalWriter writer{
        core::JournalWriter::Config{.compress_threshold = std::size_t{1} << 20}};
    for (std::int64_t i = 0; i < count; ++i) {
        core::OrderCommand cmd = gtc(kSpot, first + i, 100, core::OrderAction::ASK, 10, 1);
        cmd.timestamp = 1'700'000'000'000'000'000;
        writer.append(cmd, first + i);
    }
    const std::span<const std::byte> frame = writer.take_block();
    return {frame.begin(), frame.end()};
}

std::vector<std::byte> damaged(std::vector<std::byte> frame) {
    frame[core::kFrameHeaderBytes + 3] ^= std::byte{0x10};
    return frame;
}

std::vector<std::byte> joined(std::initializer_list<std::vector<std::byte>> frames) {
    std::vector<std::byte> out;
    for (const std::vector<std::byte>& frame : frames) {
        out.insert(out.end(), frame.begin(), frame.end());
    }
    return out;
}

std::vector<std::byte> persist_frame(std::int64_t sequence, std::int64_t snapshot) {
    core::JournalWriter writer{
        core::JournalWriter::Config{.compress_threshold = std::size_t{1} << 20}};
    core::OrderCommand cmd{};
    cmd.command = OrderCommandType::PERSIST_STATE_RISK;
    cmd.order_id = snapshot;
    cmd.timestamp = 1'700'000'000'000'000'000;
    writer.append(cmd, sequence);
    const std::span<const std::byte> frame = writer.take_block();
    return {frame.begin(), frame.end()};
}

class FindJournalDamage : public ::testing::Test {
protected:
    FindJournalDamage() { engine.set_storage(store); }

    oeme::test::TempFolder folder{"journal_damage"};
    core::FileSnapshotStorage store{folder.path(), "node"};
    core::PipelinedExchangeCore engine{core::ExchangeCoreConfig{},
                                       core::PipelineConfig{.ring_buffer_size = 1'024}};

    void partition(std::int64_t base, std::int32_t number, std::span<const std::byte> bytes) {
        write_file_bytes(store.journal_path(base, number), bytes);
    }
    [[nodiscard]] JournalDamageFound find(std::int64_t snapshot) {
        return find_journal_damage(engine, store, snapshot);
    }
};

TEST_F(FindJournalDamage, AWholeJournalHasNone) {
    partition(100, 1, joined({journal_frame(0, 3), journal_frame(3, 3)}));
    partition(100, 2, journal_frame(6, 2));
    const JournalDamageFound found = find(100);
    EXPECT_TRUE(found.none);
    EXPECT_FALSE(found.at_tail);
    EXPECT_TRUE(found.error.empty()) << found.error;
}

TEST_F(FindJournalDamage, ATornTailIsNoDamage) {
    const std::vector<std::byte> torn = journal_frame(3, 3);
    std::vector<std::byte> last = journal_frame(0, 3);
    last.insert(last.end(), torn.begin(),
                torn.begin() + static_cast<std::ptrdiff_t>(torn.size() / 2));
    partition(100, 1, last);
    const JournalDamageFound found = find(100);
    EXPECT_TRUE(found.none);
    EXPECT_TRUE(found.error.empty()) << found.error;
}

TEST_F(FindJournalDamage, DamageInTheLastPartitionOfTheNewestBaseIsAtTheTail) {
    partition(100, 1, journal_frame(0, 3));
    const std::vector<std::byte> kept = journal_frame(3, 2);
    const std::vector<std::byte> last =
        joined({kept, damaged(journal_frame(5, 2)), journal_frame(7, 2)});
    partition(100, 2, last);
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_TRUE(found.at_tail);
    EXPECT_TRUE(found.error.empty()) << found.error;
    EXPECT_EQ(found.base, 100);
    EXPECT_EQ(found.partition, 2);
    EXPECT_EQ(found.offset, kept.size()) << "where the damaged frame begins";
    EXPECT_EQ(found.size, last.size());
    EXPECT_EQ(found.last_kept, 4) << "the last command read whole before the damage";
}

TEST_F(FindJournalDamage, DamageBeforeTheLastPartitionIsNotAtTheTail) {
    partition(100, 1, joined({damaged(journal_frame(0, 2)), journal_frame(2, 2)}));
    partition(100, 2, journal_frame(4, 2));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_FALSE(found.at_tail) << "acknowledged frames follow it in partition 2";
    EXPECT_EQ(found.base, 100);
    EXPECT_EQ(found.partition, 1);
    EXPECT_EQ(found.offset, 0U);
}

TEST_F(FindJournalDamage, DamageInTheLastPartitionOfAnOlderBaseIsNotAtTheTail) {
    partition(100, 1,
              joined({journal_frame(0, 2), damaged(journal_frame(2, 2)), journal_frame(4, 2)}));
    partition(200, 1, journal_frame(6, 2));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_FALSE(found.at_tail) << "the journal went on in base 200";
    EXPECT_EQ(found.base, 100);
    const JournalDamageFound later = find(200);
    EXPECT_TRUE(later.none);
    EXPECT_TRUE(later.error.empty()) << later.error;
}

TEST_F(FindJournalDamage, AMissingPartitionIsRefused) {
    partition(100, 1, journal_frame(0, 2));
    partition(100, 3,
              joined({journal_frame(4, 2), damaged(journal_frame(6, 2)), journal_frame(8, 2)}));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none) << "partition 2 is missing";
    EXPECT_FALSE(found.error.empty() && found.at_tail)
        << "a cut was allowed past a missing partition";
}

std::vector<std::byte> of_a_later_version(std::vector<std::byte> frame) {
    const auto put_word = [&frame](std::size_t at, std::uint32_t value) {
        for (std::size_t i = 0; i < 4; ++i) {
            frame[at + i] = static_cast<std::byte>((value >> (24 - 8 * i)) & 0xFFU);
        }
    };
    put_word(0, core::kJournalMagic | (core::kJournalVersion + 1));
    put_word(12, core::crc32(std::span<const std::byte>{frame}.first(12)));
    return frame;
}

TEST_F(FindJournalDamage, AFrameOfAnotherVersionIsRefusedEvenAtTheTail) {
    partition(100, 1, joined({journal_frame(0, 2), of_a_later_version(journal_frame(2, 2))}));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_NE(found.error.find("another version"), std::string::npos) << found.error;
}

TEST_F(FindJournalDamage, AnOrphanBaseAfterTheSnapshotIsNotRead) {
    partition(100, 1, joined({journal_frame(0, 3), journal_frame(3, 2)}));
    partition(300, 1,
              joined({journal_frame(10, 2), damaged(journal_frame(12, 2)), journal_frame(14, 2)}));
    partition(500, 1, journal_frame(20, 2));
    partition(500, 3, journal_frame(24, 2));
    const JournalDamageFound found = find(100);
    EXPECT_TRUE(found.none) << "base " << found.base;
    EXPECT_FALSE(found.at_tail);
    EXPECT_TRUE(found.error.empty()) << found.error;
    EXPECT_EQ(found.base, 0);
}

TEST_F(FindJournalDamage, TheChainIsFollowedIntoTheBaseItsPersistNames) {
    partition(100, 1, joined({journal_frame(0, 3), persist_frame(3, 200)}));
    const std::vector<std::byte> kept = journal_frame(4, 2);
    const std::vector<std::byte> last =
        joined({kept, damaged(journal_frame(6, 2)), journal_frame(8, 2)});
    partition(200, 1, last);
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_TRUE(found.at_tail) << "the last partition of the last base of the chain";
    EXPECT_TRUE(found.error.empty()) << found.error;
    EXPECT_EQ(found.base, 200);
    EXPECT_EQ(found.partition, 1);
    EXPECT_EQ(found.offset, kept.size());
    EXPECT_EQ(found.size, last.size());
    EXPECT_EQ(found.last_kept, 5) << "read across the chain, the persist record included";
}

TEST_F(FindJournalDamage, APersistNamingABaseWithNoJournalEndsTheChain) {
    partition(100, 1, joined({journal_frame(0, 3), persist_frame(3, 200)}));
    partition(300, 1,
              joined({journal_frame(10, 2), damaged(journal_frame(12, 2)), journal_frame(14, 2)}));
    const JournalDamageFound found = find(100);
    EXPECT_TRUE(found.none) << "base " << found.base;
    EXPECT_TRUE(found.error.empty()) << found.error;
}

TEST_F(FindJournalDamage, DamageAtTheTailWithAnOrphanThatMayHaveFollowedIsNotAtTheTail) {
    partition(50, 1, journal_frame(40, 2));
    partition(100, 1,
              joined({journal_frame(0, 2), damaged(journal_frame(2, 2)), journal_frame(4, 2)}));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_FALSE(found.at_tail) << "the journal may have gone on in base 50";
    EXPECT_TRUE(found.error.empty()) << found.error;
    EXPECT_EQ(found.base, 100);
}

TEST_F(FindJournalDamage, AnOlderBaseThatLeadsIntoTheChainLeavesTheTailToBeCut) {
    partition(50, 1, joined({journal_frame(40, 2), persist_frame(42, 100)}));
    partition(100, 1,
              joined({journal_frame(0, 2), damaged(journal_frame(2, 2)), journal_frame(4, 2)}));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_TRUE(found.at_tail);
    EXPECT_TRUE(found.error.empty()) << found.error;
    EXPECT_EQ(found.base, 100);
    EXPECT_EQ(found.offset, journal_frame(0, 2).size());
}

TEST_F(FindJournalDamage, ABaseWhosePartitionsDoNotBeginAtOneIsRefused) {
    partition(100, 2, journal_frame(0, 2));
    partition(100, 3,
              joined({journal_frame(2, 2), damaged(journal_frame(4, 2)), journal_frame(6, 2)}));
    const JournalDamageFound found = find(100);
    EXPECT_FALSE(found.none);
    EXPECT_FALSE(found.at_tail);
    EXPECT_NE(found.error.find("has no partition 1"), std::string::npos) << found.error;
}

class CuttingNode {
public:
    CuttingNode(config::NodeConfig config,
                const std::filesystem::path& log_file,
                NodeHooks hooks = {})
        : file_{std::fopen(log_file.c_str(), "a")},
          path_{log_file},
          log_{config.name, file_},
          node_{std::move(config), reference(), log_, std::move(hooks)} {
        node_.truncate_damaged_tail();
        result_ = std::async(std::launch::async, [this] { return node_.run(signals_); });
    }
    ~CuttingNode() {
        signals_.stop.store(true);
        if (result_.valid()) {
            result_.wait();
        }
        std::fclose(file_);
    }
    CuttingNode(const CuttingNode&) = delete;
    CuttingNode& operator=(const CuttingNode&) = delete;

    std::optional<int> exit(std::chrono::milliseconds wait = 60s) {
        if (result_.wait_for(wait) != std::future_status::ready) {
            return std::nullopt;
        }
        return result_.get();
    }
    int stop() {
        signals_.stop.store(true);
        return exit().value_or(-1);
    }
    [[nodiscard]] bool logged(std::string_view event) const {
        const std::string needle = "\"event\":\"" + std::string{event} + "\"";
        return eventually([&] { return text_of(path_).find(needle) != std::string::npos; });
    }

private:
    std::FILE* file_;
    std::filesystem::path path_;
    LifecycleLog log_;
    NodeSignals signals_;
    Node node_;
    std::future<int> result_;
};

constexpr std::int64_t kFirstDeposit = 9'001;
constexpr std::int64_t kMostDeposits = 16;

std::int64_t amount_of(std::int64_t transaction) {
    return std::int64_t{1} << (transaction - kFirstDeposit);
}

void deposit_each(core::PipelinedExchangeCore& engine, std::int64_t first, std::int64_t count) {
    for (std::int64_t transaction = first; transaction < first + count; ++transaction) {
        core::OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = 101;
        cmd.symbol = 15;
        cmd.price = amount_of(transaction);
        cmd.order_id = transaction;
        cmd.order_type =
            static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
        cmd.timestamp = wall_ns();
        ASSERT_TRUE(engine.await(engine.submit_service(cmd))) << transaction;
    }
}

void drop_newest_snapshot(const config::NodeConfig& c) {
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    std::ranges::sort(ids);
    ASSERT_GE(ids.size(), 2U);
    ASSERT_TRUE(store.drop_snapshot(ids.back()));
}

void deposits_then_crash(const config::NodeConfig& c,
                         const std::filesystem::path& log,
                         std::int64_t first,
                         std::int64_t count) {
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& engine, std::uint64_t) {
        serving.store(&engine);
    };
    {
        Running primary{c, reference(), log, hooks};
        ASSERT_TRUE(primary.logged("serving")) << text_of(log);
        ASSERT_NE(serving.load(), nullptr);
        ASSERT_NO_FATAL_FAILURE(deposit_each(*serving.load(), first, count));
        ASSERT_EQ(primary.stop(), kExitStopped);
    }
    ASSERT_NO_FATAL_FAILURE(drop_newest_snapshot(c));
}

struct FrameRead {
    std::size_t at = 0;
    std::int64_t last_sequence = -1;
    std::vector<std::int64_t> deposits;
};

std::vector<FrameRead> frames_read(std::span<const std::byte> bytes) {
    const std::vector<std::size_t> starts = frame_starts(bytes);
    std::vector<FrameRead> out;
    for (std::size_t i = 0; i < starts.size(); ++i) {
        const std::size_t end = i + 1 < starts.size() ? starts[i + 1] : bytes.size();
        FrameRead frame{.at = starts[i], .last_sequence = -1, .deposits = {}};
        static_cast<void>(
            core::read_journal(bytes.subspan(starts[i], end - starts[i]),
                               [&frame](const core::OrderCommand& cmd, std::int64_t sequence) {
                                   frame.last_sequence = sequence;
                                   if (cmd.command == OrderCommandType::BALANCE_ADJUSTMENT
                                       && cmd.uid == 101 && cmd.order_id >= kFirstDeposit
                                       && cmd.order_id < kFirstDeposit + kMostDeposits) {
                                       frame.deposits.push_back(cmd.order_id);
                                   }
                               }));
        out.push_back(std::move(frame));
    }
    return out;
}

struct NewestJournal {
    std::int64_t snapshot = -1;
    std::vector<std::filesystem::path> partitions;
    std::vector<std::int32_t> numbers;
};

NewestJournal newest_journal(const config::NodeConfig& c) {
    core::FileSnapshotStorage store{run_folder(c, 1), c.name};
    NewestJournal out;
    const std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    if (ids.empty()) {
        return out;
    }
    out.snapshot = std::ranges::max(ids);
    out.numbers = store.journal_partitions(out.snapshot);
    for (const std::int32_t number : out.numbers) {
        out.partitions.push_back(store.journal_path(out.snapshot, number));
    }
    return out;
}

NodeHooks balance_at_start(std::atomic<std::int64_t>& balance) {
    NodeHooks hooks;
    hooks.serving = [&balance](core::PipelinedExchangeCore& engine, std::uint64_t) {
        const auto report = engine.single_user_report(101);
        const bool known = report.has_value() && report->balances.contains(15);
        balance.store(known ? report->balances.at(15) : -1);
    };
    return hooks;
}

TEST(PrimaryNode, ARecoveryHoldsItsTimeFromTheLastJournaledStampNotFromItsSnapshot) {
    struct FloorCleared {
        FloorCleared() { core::clear_wall_clock_floor(); }
        ~FloorCleared() { core::clear_wall_clock_floor(); }
        FloorCleared(const FloorCleared&) = delete;
        FloorCleared& operator=(const FloorCleared&) = delete;
    } const cleared;
    oeme::test::TempFolder folder{"node_hold_journal"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    const std::int64_t later = wall_ns() + 3'600 * 1'000'000'000LL;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks first;
    first.serving = [&serving](core::PipelinedExchangeCore& engine, std::uint64_t) {
        serving.store(&engine);
    };
    {
        Running primary{c, reference(), folder.path() / "log1", first};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        ASSERT_NE(serving.load(), nullptr);
        core::OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = 101;
        cmd.symbol = 15;
        cmd.price = 1'000;
        cmd.order_id = kFirstDeposit;
        cmd.order_type =
            static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
        cmd.timestamp = later;
        ASSERT_TRUE(serving.load()->await(serving.load()->submit_service(cmd)));
        ASSERT_EQ(primary.stop(), kExitStopped);
    }
    ASSERT_NO_FATAL_FAILURE(drop_newest_snapshot(c));

    std::atomic<std::int64_t> replayed{0};
    std::atomic<std::int64_t> floor{0};
    NodeHooks second;
    second.serving = [&replayed, &floor](core::PipelinedExchangeCore& engine, std::uint64_t) {
        replayed.store(engine.replayed_time());
        floor.store(core::wall_clock_floor());
    };
    const auto log2 = folder.path() / "log2";
    Running primary{c, config::ReferenceData{}, log2, second};
    ASSERT_TRUE(primary.logged("serving")) << text_of(log2);
    ASSERT_TRUE(primary.logged("recovered", 0ms)) << text_of(log2);
    EXPECT_EQ(replayed.load(), later) << "the replayed journal did not move the replayed time";
    EXPECT_EQ(floor.load(), later);
    EXPECT_TRUE(primary.logged("clock_behind", 0ms)) << text_of(log2);
    const std::string said = text_of(log2);
    EXPECT_NE(said.find("\"last_stamp\":" + std::to_string(later)), std::string::npos) << said;
    EXPECT_GE(core::wall_clock_ns(), later) << "the node's time stands at the journal's last stamp";
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(PrimaryNode, TruncateDamagedTailCutsTheLastPartitionAtItsDamageAndRecoversWhatCameBefore) {
    oeme::test::TempFolder folder{"node_cut_tail"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    ASSERT_NO_FATAL_FAILURE(deposits_then_crash(c, folder.path() / "log1", kFirstDeposit, 5));
    const NewestJournal journal = newest_journal(c);
    ASSERT_FALSE(journal.partitions.empty());
    const std::filesystem::path last = journal.partitions.back();
    std::vector<std::byte> bytes = file_bytes(last);
    const std::vector<FrameRead> frames = frames_read(bytes);

    const auto hit = std::ranges::find_if(frames, [](const FrameRead& frame) {
        return std::ranges::find(frame.deposits, kFirstDeposit + 2) != frame.deposits.end();
    });
    ASSERT_NE(hit, frames.end());
    ASSERT_NE(hit, frames.begin());
    ASSERT_NE(std::next(hit), frames.end()) << "a damaged last frame reads as a torn tail";
    std::int64_t kept = 0;
    for (auto frame = frames.begin(); frame != hit; ++frame) {
        for (const std::int64_t transaction : frame->deposits) {
            kept += amount_of(transaction);
        }
    }
    const std::int64_t last_kept = std::prev(hit)->last_sequence;
    const std::size_t cut_at = hit->at;
    bytes[cut_at + core::kFrameHeaderBytes + 3] ^= std::byte{0x10};
    write_file_bytes(last, bytes);

    std::atomic<std::int64_t> balance{-2};
    {
        CuttingNode again{c, folder.path() / "log2", balance_at_start(balance)};
        ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
        EXPECT_EQ(balance.load(), 1'000 + kept) << "what came before the damage, and nothing after";
        const std::string line = log_line(folder.path() / "log2", "journal_tail_cut");
        ASSERT_FALSE(line.empty()) << text_of(folder.path() / "log2");
        EXPECT_EQ(number_in(line, "snapshot"), journal.snapshot) << line;
        EXPECT_EQ(number_in(line, "base"), journal.snapshot) << line;
        EXPECT_EQ(number_in(line, "partition"), journal.numbers.back()) << line;
        EXPECT_EQ(number_in(line, "at_byte"), static_cast<std::int64_t>(cut_at)) << line;
        EXPECT_EQ(number_in(line, "bytes"), static_cast<std::int64_t>(bytes.size() - cut_at))
            << line;
        EXPECT_EQ(number_in(line, "last_kept"), last_kept) << line;
        EXPECT_EQ(number_in(line, "from"), last_kept + 1) << line;
        EXPECT_EQ(again.stop(), kExitStopped);
    }
    EXPECT_EQ(file_bytes(last).size(), cut_at) << "the partition cut at the damage, on disk";
}

TEST(PrimaryNode, APlainStartOnDamageBeforeAWholeUnsyncedFrameSaysHowToFindItAndTheCut) {
    oeme::test::TempFolder folder{"node_damage_see"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    ASSERT_NO_FATAL_FAILURE(deposits_then_crash(c, folder.path() / "log1", kFirstDeposit, 5));
    const NewestJournal journal = newest_journal(c);
    ASSERT_FALSE(journal.partitions.empty());
    const std::filesystem::path last = journal.partitions.back();
    std::vector<std::byte> bytes = file_bytes(last);
    const std::vector<FrameRead> frames = frames_read(bytes);
    const auto hit = std::ranges::find_if(frames, [](const FrameRead& frame) {
        return std::ranges::find(frame.deposits, kFirstDeposit + 2) != frame.deposits.end();
    });
    ASSERT_NE(hit, frames.end());
    ASSERT_NE(std::next(hit), frames.end()) << "whole frames follow the damaged one";
    bytes[hit->at + core::kFrameHeaderBytes + 3] ^= std::byte{0x10};
    write_file_bytes(last, bytes);

    {
        Running plain{c, reference(), folder.path() / "log2"};
        EXPECT_EQ(plain.exit(), kExitCannotStart);
    }
    const std::string line = log_line(folder.path() / "log2", "cannot_start");
    ASSERT_FALSE(line.empty()) << text_of(folder.path() / "log2");
    EXPECT_NE(line.find("recovery refused"), std::string::npos) << line;
    EXPECT_NE(line.find("\"see\":\"oeme-journal dump on the run folder"), std::string::npos)
        << line;
    EXPECT_NE(line.find("--truncate-damaged-tail"), std::string::npos) << line;
    EXPECT_EQ(file_bytes(last), bytes) << "a plain start cuts nothing";

    {
        CuttingNode again{c, folder.path() / "log3"};
        ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log3");
        EXPECT_FALSE(log_line(folder.path() / "log3", "journal_tail_cut").empty());
        EXPECT_EQ(again.stop(), kExitStopped);
    }
}

TEST(PrimaryNode, TruncateDamagedTailOnAWholeJournalCutsNothing) {
    oeme::test::TempFolder folder{"node_cut_whole"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    ASSERT_NO_FATAL_FAILURE(deposits_then_crash(c, folder.path() / "log1", kFirstDeposit, 3));
    const NewestJournal journal = newest_journal(c);
    ASSERT_FALSE(journal.partitions.empty());
    const std::vector<std::byte> before = file_bytes(journal.partitions.back());

    std::atomic<std::int64_t> balance{-2};
    {
        CuttingNode again{c, folder.path() / "log2", balance_at_start(balance)};
        ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
        EXPECT_EQ(balance.load(), 1'000 + 1 + 2 + 4);
        const std::string log = text_of(folder.path() / "log2");
        EXPECT_NE(log.find("\"event\":\"journal_tail_whole\""), std::string::npos) << log;
        EXPECT_EQ(log.find("\"event\":\"journal_tail_cut\""), std::string::npos) << log;
        EXPECT_EQ(again.stop(), kExitStopped);
    }
    EXPECT_EQ(file_bytes(journal.partitions.back()), before);
}

TEST(PrimaryNode, TruncateDamagedTailRefusesDamageBeforeTheLastPartitionAndCutsNothing) {
    oeme::test::TempFolder folder{"node_cut_early"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    ASSERT_NO_FATAL_FAILURE(deposits_then_crash(c, folder.path() / "log1", kFirstDeposit, 3));
    ASSERT_NO_FATAL_FAILURE(deposits_then_crash(c, folder.path() / "log2", kFirstDeposit + 3, 2));
    const NewestJournal journal = newest_journal(c);
    ASSERT_GE(journal.partitions.size(), 2U);
    std::vector<std::byte> first = file_bytes(journal.partitions.front());
    const std::vector<std::size_t> starts = frame_starts(first);
    ASSERT_GE(starts.size(), 2U);
    first[starts[0] + core::kFrameHeaderBytes + 3] ^= std::byte{0x10};
    write_file_bytes(journal.partitions.front(), first);
    std::vector<std::vector<std::byte>> before;
    for (const std::filesystem::path& partition : journal.partitions) {
        before.push_back(file_bytes(partition));
    }

    {
        CuttingNode again{c, folder.path() / "log3"};
        EXPECT_EQ(again.exit(), kExitCannotStart);
    }
    const std::string log = text_of(folder.path() / "log3");
    EXPECT_NE(log.find("\"event\":\"cannot_start\""), std::string::npos) << log;
    EXPECT_NE(log.find("the damage is not the tail"), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"journal_tail_cut\""), std::string::npos) << log;
    for (std::size_t i = 0; i < journal.partitions.size(); ++i) {
        EXPECT_EQ(file_bytes(journal.partitions[i]), before[i]) << journal.partitions[i];
    }
}

TEST(PrimaryNode, TruncateDamagedTailIgnoresAnOrphanBase) {
    oeme::test::TempFolder folder{"node_cut_orphan"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    ASSERT_NO_FATAL_FAILURE(deposits_then_crash(c, folder.path() / "log1", kFirstDeposit, 3));
    const NewestJournal journal = newest_journal(c);
    ASSERT_GE(journal.snapshot, 0);
    const std::filesystem::path orphan =
        core::FileSnapshotStorage{run_folder(c, 1), c.name}.journal_path(journal.snapshot + 1'000,
                                                                         1);
    const std::vector<std::byte> damage =
        joined({journal_frame(0, 2), damaged(journal_frame(2, 2)), journal_frame(4, 2)});
    write_file_bytes(orphan, damage);

    std::atomic<std::int64_t> balance{-2};
    {
        CuttingNode again{c, folder.path() / "log2", balance_at_start(balance)};
        ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
        EXPECT_EQ(balance.load(), 1'000 + 1 + 2 + 4) << "the chain's journal, replayed whole";
        const std::string log = text_of(folder.path() / "log2");
        EXPECT_NE(log.find("\"event\":\"journal_tail_whole\""), std::string::npos) << log;
        EXPECT_EQ(log.find("\"event\":\"journal_tail_cut\""), std::string::npos) << log;
        EXPECT_EQ(again.stop(), kExitStopped);
    }
    EXPECT_EQ(file_bytes(orphan), damage) << "nothing cut in the orphan";
}

TEST(StandbyNode, RefusesToTruncateADamagedTailAsAWitnessDoes) {
    oeme::test::TempFolder folder{"node_cut_standby"};
    const Pair pair = replicated_pair(folder.path());
    {
        CuttingNode standby{pair.s, folder.path() / "slog"};
        EXPECT_EQ(standby.exit(), kExitCannotStart);
    }
    std::string log = text_of(folder.path() / "slog");
    EXPECT_NE(log.find("\"event\":\"cannot_start\""), std::string::npos) << log;
    EXPECT_NE(log.find("for a primary's start"), std::string::npos) << log;

    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    {
        CuttingNode witness{w, folder.path() / "wlog"};
        EXPECT_EQ(witness.exit(), kExitCannotStart);
    }
    log = text_of(folder.path() / "wlog");
    EXPECT_NE(log.find("for a primary's start"), std::string::npos) << log;
}
std::string scrape(std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(port);
    where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    std::string answer;
    if (::connect(fd, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) == 0) {
        const std::string request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
        static_cast<void>(::send(fd, request.data(), request.size(), 0));
        std::array<char, 4'096> chunk{};
        ssize_t got = 0;
        while ((got = ::recv(fd, chunk.data(), chunk.size(), 0)) > 0) {
            answer.append(chunk.data(), static_cast<std::size_t>(got));
        }
    }
    ::close(fd);
    return answer;
}

std::optional<std::int64_t> sample_of(const std::string& text, const std::string& name) {
    const std::string key = "\n" + name + " ";
    const std::size_t at = text.find(key);
    if (at == std::string::npos) {
        return std::nullopt;
    }
    return std::stoll(text.substr(at + key.size()));
}

TEST(ReplicaNode, ThePrimarysMetricsSayItsReplicaIsConnectedAndHowFarItWasSent) {
    oeme::test::TempFolder folder{"node_replica_metrics"};
    config::NodeConfig p = node_config(folder.path() / "p");
    p.replication_async_port = free_port();
    p.metrics_port = free_port();
    config::NodeConfig r = p;
    r.role = "REPLICA";
    r.node_id = 3;
    r.journal_dir = (folder.path() / "r").string();
    r.replication_async_port = 0;
    r.metrics_port = 0;
    r.standby_of = "127.0.0.1:" + std::to_string(p.replication_async_port);
    std::atomic<std::int64_t> last_journaled{-1};
    NodeHooks hooks;
    hooks.serving = [&last_journaled](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            last_journaled.store(bid_and_cancel(core, 1));
        }
    };
    Running primary{p, reference(), folder.path() / "plog", hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    ASSERT_GT(last_journaled.load(), 0);
    std::string alone = scrape(p.metrics_port);
    for (const auto until = std::chrono::steady_clock::now() + 30s;
         !sample_of(alone, "oeme_replica_connected").has_value()
         && std::chrono::steady_clock::now() < until;) {
        std::this_thread::sleep_for(10ms);
        alone = scrape(p.metrics_port);
    }
    EXPECT_NE(alone.find("\noeme_replica_connected 0\n"), std::string::npos) << alone;
    EXPECT_NE(alone.find("\noeme_replica_sent -1\n"), std::string::npos) << alone;

    Running replica{r, {}, folder.path() / "rlog"};
    ASSERT_TRUE(replica.logged("seeded")) << text_of(folder.path() / "rlog");
    ASSERT_TRUE(replica.logged("primary_connected")) << text_of(folder.path() / "rlog");
    std::string text;
    bool caught_up = false;
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (!caught_up && std::chrono::steady_clock::now() < deadline) {
        text = scrape(p.metrics_port);
        const std::optional<std::int64_t> connected = sample_of(text, "oeme_replica_connected");
        const std::optional<std::int64_t> sent = sample_of(text, "oeme_replica_sent");
        const std::optional<std::int64_t> results =
            sample_of(text, "oeme_sequence{stage=\"results\"}");
        caught_up = connected == 1 && sent.has_value() && results.has_value()
                    && *sent == last_journaled.load() && *sent <= *results;
        if (!caught_up) {
            std::this_thread::sleep_for(10ms);
        }
    }
    EXPECT_TRUE(caught_up) << "the last command journaled is " << last_journaled.load() << "\n"
                           << text;
    EXPECT_EQ(sample_of(text, "oeme_replica_seeds_total"), 1) << text;
    EXPECT_GE(sample_of(text, "oeme_replica_connections_total").value_or(0), 1) << text;
    EXPECT_EQ(sample_of(text, "oeme_replica_refused_total"), 0) << text;
    EXPECT_NE(text.find("# TYPE oeme_replica_sent gauge\n"), std::string::npos) << text;

    EXPECT_EQ(replica.stop(), kExitStopped);
    const auto gone = std::chrono::steady_clock::now() + 30s;
    while (sample_of(scrape(p.metrics_port), "oeme_replica_connected") != 0
           && std::chrono::steady_clock::now() < gone) {
        std::this_thread::sleep_for(10ms);
    }
    const std::string after = scrape(p.metrics_port);
    EXPECT_EQ(sample_of(after, "oeme_replica_connected"), 0) << after;
    EXPECT_EQ(sample_of(after, "oeme_replica_sent"), -1) << "none following: " << after;
    EXPECT_EQ(primary.stop(), kExitStopped);
}

std::array<std::byte, kWitnessBytes> witness_query() {
    std::array<std::byte, kWitnessBytes> out{};
    encode_witness(WitnessMessage{.magic = kWitnessAsk,
                                  .kind = static_cast<std::uint32_t>(Ask::QUERY),
                                  .node = 9,
                                  .lease_ms = 0,
                                  .epoch = 0,
                                  .applied = 0},
                   out.data());
    return out;
}

std::optional<WitnessMessage> query_on(core::ReplicationLink& link) {
    const std::array<std::byte, kWitnessBytes> ask = witness_query();
    std::array<std::byte, kWitnessBytes> say{};
    if (!link.send(ask) || !read_all(link, say)) {
        return std::nullopt;
    }
    return decode_witness(say.data());
}

std::optional<WitnessMessage> query_from(const char* source, std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return std::nullopt;
    }
    sockaddr_in from{};
    from.sin_family = AF_INET;
    from.sin_port = 0;
    if (::inet_pton(AF_INET, source, &from.sin_addr) != 1) {
        ::close(fd);
        return std::nullopt;
    }
    sockaddr_in to{};
    to.sin_family = AF_INET;
    to.sin_port = htons(port);
    to.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    const timeval patience{.tv_sec = 2, .tv_usec = 0};
    static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof(patience)));
    std::optional<WitnessMessage> out;
    const std::array<std::byte, kWitnessBytes> ask = witness_query();
    if (::bind(fd, reinterpret_cast<const sockaddr*>(&from), sizeof(from)) == 0
        && ::connect(fd, reinterpret_cast<const sockaddr*>(&to), sizeof(to)) == 0
        && ::send(fd, ask.data(), ask.size(), 0) == static_cast<ssize_t>(ask.size())) {
        std::array<std::byte, kWitnessBytes> say{};
        std::size_t have = 0;
        while (have < say.size()) {
            const ssize_t got = ::recv(fd, say.data() + have, say.size() - have, 0);
            if (got <= 0) {
                break;
            }
            have += static_cast<std::size_t>(got);
        }
        if (have == say.size()) {
            out = decode_witness(say.data());
        }
    }
    ::close(fd);
    return out;
}

TEST(WitnessLimits, ASilentConnectionIsClosedAfterTheIdleTimeoutAndItsClientAsksAgainOnANewOne) {
    oeme::test::TempFolder folder{"witness_idle"};
    ServingWitness witness{folder.path(), core::PeerKey{},
                           WitnessLimits{.idle_timeout = 500ms, .per_address = 16}};
    std::unique_ptr<core::ReplicationLink> silent =
        core::tcp_connect("127.0.0.1", witness.server.port(), 1s);
    ASSERT_NE(silent, nullptr);
    const auto opened = std::chrono::steady_clock::now();
    EXPECT_TRUE(closes(*silent)) << "a silent connection was held past the idle timeout";
    EXPECT_GE(std::chrono::steady_clock::now() - opened, 400ms) << "closed before its timeout";
    EXPECT_EQ(witness.server.idle_closed(), 1U);

    WitnessClient holder{witness.where()};
    for (int i = 0; i < 10; ++i) {
        const auto renewed = holder.ask(Ask::RENEW, 1, 1, 0, 1s);
        ASSERT_TRUE(renewed.has_value()) << "renewal " << i;
        EXPECT_EQ(renewed->kind, 1U);
        std::this_thread::sleep_for(100ms);
    }
    EXPECT_EQ(witness.server.idle_closed(), 1U) << "a renewing holder's link was taken for idle";

    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (witness.server.idle_closed() < 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    ASSERT_EQ(witness.server.idle_closed(), 2U);
    const auto asked = holder.ask(Ask::QUERY, 1, 1, 0, 1s);
    ASSERT_TRUE(asked.has_value()) << "the question went on the link the witness had closed";
    EXPECT_EQ(asked->epoch, 1U);
    EXPECT_EQ(asked->node, 1U);
}

TEST(WitnessLimits,
     AnAddressHoldingItsMostHasTheNextConnectionClosedAndCountedWhileOthersAreServed) {
    oeme::test::TempFolder folder{"node_witness_per_address"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_connections_per_address = 2;
    w.metrics_port = free_port();
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(folder.path() / "wlog");
    const auto port = static_cast<std::uint16_t>(w.witness_port);
    std::unique_ptr<core::ReplicationLink> first = core::tcp_connect("127.0.0.1", port, 1s);
    std::unique_ptr<core::ReplicationLink> second = core::tcp_connect("127.0.0.1", port, 1s);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);
    ASSERT_TRUE(query_on(*first).has_value());
    ASSERT_TRUE(query_on(*second).has_value());

    std::unique_ptr<core::ReplicationLink> third = core::tcp_connect("127.0.0.1", port, 1s);
    ASSERT_NE(third, nullptr) << "the kernel completes it; the witness is the one to close it";
    EXPECT_TRUE(closes(*third)) << "a third connection from one address was held";
    EXPECT_TRUE(witness.logged("witness_connection_refused")) << text_of(folder.path() / "wlog");
    EXPECT_NE(text_of(folder.path() / "wlog").find(R"("address":"127.0.0.1")"), std::string::npos)
        << text_of(folder.path() / "wlog");

    const std::optional<WitnessMessage> own = query_on(*first);
    ASSERT_TRUE(own.has_value()) << "a connection held before the refusal went with it";
    EXPECT_EQ(own->magic, kWitnessSay);
    EXPECT_EQ(own->epoch, 1U);
    EXPECT_TRUE(query_from("127.0.0.2", port).has_value()) << "another address was refused";

    first->close();
    first.reset();
    std::this_thread::sleep_for(200ms);
    std::unique_ptr<core::ReplicationLink> again = core::tcp_connect("127.0.0.1", port, 1s);
    ASSERT_NE(again, nullptr);
    EXPECT_TRUE(query_on(*again).has_value()) << "refused with one of its own gone";

    const std::string metrics = scrape(w.metrics_port);
    EXPECT_EQ(sample_of(metrics, "oeme_witness_connections_refused_total"), 1) << metrics;
    EXPECT_EQ(sample_of(metrics, "oeme_witness_idle_closed_total"), 0) << metrics;
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(WitnessNode, AClaimFromTheHolderAtItsOwnEpochRenewsNothingAndAnUnknownKindChangesNothing) {
    oeme::test::TempFolder folder{"node_witness_kind"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.witness_lease_ms = 200;
    const std::string where = "127.0.0.1:" + std::to_string(w.witness_port);
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready"));
    WitnessClient holder{where};
    WitnessClient claimant{where};
    ASSERT_EQ(holder.ask(Ask::RENEW, 1, 1, 0, 1s).value_or(WitnessMessage{}).kind, 1U);
    for (int i = 0; i < 4; ++i) {
        const auto claimed = holder.ask(Ask::CLAIM, 1, 1, 10, 1s);
        ASSERT_TRUE(claimed.has_value());
        EXPECT_EQ(claimed->kind, 0U) << "the holder was granted the role it holds";
        EXPECT_EQ(claimed->epoch, 1U);
        std::this_thread::sleep_for(100ms);
    }
    const auto granted = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(granted.has_value());
    EXPECT_EQ(granted->kind, 1U) << "the holder's own claims renewed its lease";
    EXPECT_EQ(granted->epoch, 2U);
    EXPECT_EQ(granted->node, 2U);

    ASSERT_EQ(claimant.ask(Ask::RENEW, 2, 2, 1, 1s).value_or(WitnessMessage{}).kind, 1U);
    ASSERT_TRUE(witness.logged("holder_alone"));
    const auto unknown = claimant.ask(static_cast<Ask>(9), 2, 2, 0, 1s);
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(unknown->kind, 0U) << "a kind not known was granted";
    const auto asked = holder.ask(Ask::QUERY, 1, 0, 0, 1s);
    ASSERT_TRUE(asked.has_value());
    EXPECT_EQ(asked->epoch, 2U);
    EXPECT_EQ(asked->applied, 0) << "a kind not known told the witness the standby is whole";
    EXPECT_EQ(text_of(folder.path() / "wlog").find("holder_whole_again"), std::string::npos)
        << text_of(folder.path() / "wlog");
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(WitnessNode, ItsStateIsReadWholeFromAnotherThreadWhileItChanges) {
    oeme::test::TempFolder folder{"witness_state_read"};
    ServingWitness witness{folder.path(), core::PeerKey{}};
    std::atomic<bool> done{false};
    std::atomic<bool> torn{false};
    std::thread reader{[&] {
        std::uint64_t seen = 0;
        while (!done.load()) {
            const WitnessState state = witness.server.state();
            if (state.epoch < seen || state.holder != 1) {
                torn.store(true);
            }
            seen = state.epoch;
        }
    }};
    WitnessClient holder{witness.where()};
    for (std::uint64_t epoch = 1; epoch <= 20; ++epoch) {
        const auto advanced = holder.ask(Ask::ADVANCE, 1, epoch, 0, 1s);
        EXPECT_TRUE(advanced.has_value() && advanced->kind == 1 && advanced->epoch == epoch + 1)
            << "advance from " << epoch;
    }
    done.store(true);
    reader.join();
    EXPECT_FALSE(torn.load()) << "a read saw an epoch go back, or another holder";
    EXPECT_EQ(witness.server.state().epoch, 21U);
}

TEST(StandbyNode,
     PromotedWhileItsOldPrimarysPortTakesConnectionsAndAnswersNothingItSaysNotReached) {
    oeme::test::TempFolder folder{"node_told_silent"};
    const std::uint16_t primary_port = free_port();
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = primary_port;
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder.path() / "s").string();
    s.replication_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(primary_port);

    auto primary = std::make_unique<Running>(p, reference(), folder.path() / "plog");
    ASSERT_TRUE(primary->logged("serving")) << text_of(folder.path() / "plog");
    Running standby{s, {}, folder.path() / "slog"};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(folder.path() / "plog");
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(folder.path() / "slog");
    core::TcpEndpoint silent{primary_port, "127.0.0.1"};

    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("old_primary_told")) << text_of(folder.path() / "slog");
    const std::string said = text_of(folder.path() / "slog");
    const std::size_t at = said.find("\"event\":\"old_primary_told\"");
    ASSERT_NE(at, std::string::npos) << said;
    const std::string line = said.substr(at, said.find('\n', at) - at);
    EXPECT_NE(line.find("\"reached\":0"), std::string::npos)
        << "a port that answered nothing counted as told: " << line;
    ASSERT_TRUE(standby.logged("serving")) << said;
    EXPECT_EQ(standby.stop(), kExitStopped);
}

constexpr auto kNotServingResult = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);

void write_text(const std::filesystem::path& file, const std::string& text) {
    std::filesystem::create_directories(file.parent_path());
    std::ofstream{file, std::ios::trunc} << text;
}

class Scraper {
public:
    explicit Scraper(std::uint16_t port)
        : thread_{[this, port] {
              while (!done_.load()) {
                  if (scrape(port).find("oeme_") != std::string::npos) {
                      answered_.fetch_add(1);
                  }
                  std::this_thread::sleep_for(1ms);
              }
          }} {}
    ~Scraper() { stop(); }
    Scraper(const Scraper&) = delete;
    Scraper& operator=(const Scraper&) = delete;

    void stop() {
        done_.store(true);
        if (thread_.joinable()) {
            thread_.join();
        }
    }
    [[nodiscard]] std::int64_t answered() const { return answered_.load(); }

private:
    std::atomic<bool> done_{false};
    std::atomic<std::int64_t> answered_{0};
    std::thread thread_;
};

TEST(NodeState, AFileThereThatIsNotARoleAndAnEpochIsAnErrorAndAnAbsentOneIsNot) {
    oeme::test::TempFolder folder{"node_state_file"};
    const std::filesystem::path file = folder.path() / "node.state";
    const NodeStateFile absent = read_node_state_file(file);
    EXPECT_FALSE(absent.state.has_value());
    EXPECT_TRUE(absent.error.empty()) << absent.error;

    write_text(file, "role STANDBY\nepoch 3\n");
    const NodeStateFile whole = read_node_state_file(file);
    ASSERT_TRUE(whole.state.has_value()) << whole.error;
    EXPECT_TRUE(whole.error.empty()) << whole.error;
    EXPECT_EQ(whole.state->role, "STANDBY");
    EXPECT_EQ(whole.state->epoch, 3U);

    for (const char* text :
         {"", "role PRIMARY\n", "role PRIMARY\nepoch 0\n", "epoch 2\n", "role PRIMARY\nepoch two\n",
          "role WITNESS\nepoch 2\n", "role PRIMARY\nepoch 2\nholder 1\n", "role\n"}) {
        write_text(file, text);
        const NodeStateFile bad = read_node_state_file(file);
        EXPECT_FALSE(bad.state.has_value()) << "[" << text << "]";
        EXPECT_NE(bad.error.find("node.state"), std::string::npos)
            << "[" << text << "]: " << bad.error;
        EXPECT_FALSE(read_node_state(file).has_value()) << "[" << text << "]";
    }

    std::filesystem::remove(file);
    std::filesystem::create_directories(file);
    const NodeStateFile folder_there = read_node_state_file(file);
    EXPECT_FALSE(folder_there.state.has_value());
    EXPECT_FALSE(folder_there.error.empty());
}

TEST(PrimaryNode, ADamagedNodeStateRefusesTheStartRatherThanTakeTheConfiguredEpoch) {
    oeme::test::TempFolder folder{"node_state_damaged"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    const std::filesystem::path state = folder.path() / "data" / "node.state";
    write_text(state, "role PRIMARY\nepoch x\n");
    {
        Running primary{c, reference(), folder.path() / "log1"};
        EXPECT_EQ(primary.exit(), kExitCannotStart) << text_of(folder.path() / "log1");
    }
    const std::string log = text_of(folder.path() / "log1");
    EXPECT_NE(log.find("\"event\":\"cannot_start\""), std::string::npos) << log;
    EXPECT_NE(log.find("node.state"), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"run_begun\""), std::string::npos)
        << "a run begun at the configuration's epoch\n"
        << log;
    EXPECT_FALSE(std::filesystem::exists(run_folder(c, 1)));
    EXPECT_NE(folder_state(c).error.find("node.state"), std::string::npos)
        << "--state-hash took it for absent";
    const FirstStart first = first_start(c);
    EXPECT_FALSE(first.first);
    EXPECT_NE(first.error.find("node.state"), std::string::npos) << first.error;

    ASSERT_TRUE(write_node_state(state, NodeState{.role = "PRIMARY", .epoch = 4}));
    Running fixed{c, reference(), folder.path() / "log2"};
    ASSERT_TRUE(fixed.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_TRUE(std::filesystem::exists(run_folder(c, 4)));
    EXPECT_FALSE(std::filesystem::exists(run_folder(c, 1)));
    EXPECT_EQ(fixed.stop(), kExitStopped);
}

TEST(FirstStart, IsAPrimaryWhoseRunHoldsNoWholeSnapshotAsNodeStateMakesIt) {
    oeme::test::TempFolder folder{"node_first_start"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    FirstStart first = first_start(c);
    EXPECT_TRUE(first.first) << "an empty journal.dir begins a run";
    EXPECT_TRUE(first.error.empty()) << first.error;
    config::NodeConfig standby = c;
    standby.role = "STANDBY";
    EXPECT_FALSE(first_start(standby).first);
    config::NodeConfig witness = c;
    witness.role = "WITNESS";
    EXPECT_FALSE(first_start(witness).first);
    {
        Running primary{c, reference(), folder.path() / "log"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    first = first_start(c);
    EXPECT_FALSE(first.first) << "its run holds snapshots: a recovery";
    EXPECT_TRUE(first.error.empty()) << first.error;

    const std::filesystem::path state = folder.path() / "data" / "node.state";
    ASSERT_TRUE(write_node_state(state, NodeState{.role = "STANDBY", .epoch = 1}));
    EXPECT_FALSE(first_start(c).first) << "node.state makes it a standby";
    ASSERT_TRUE(write_node_state(state, NodeState{.role = "PRIMARY", .epoch = 2}));
    EXPECT_TRUE(first_start(standby).first);

    write_text(state, "role\n");
    const FirstStart damaged = first_start(c);
    EXPECT_FALSE(damaged.first);
    EXPECT_FALSE(damaged.error.empty());
    const config::NodeConfig blocked = node_config(folder.path() / "blocked");
    write_text(run_folder(blocked, 1), "a file where the run's folder goes\n");
    const FirstStart not_a_folder = first_start(blocked);
    EXPECT_FALSE(not_a_folder.first);
    EXPECT_NE(not_a_folder.error.find("run-1"), std::string::npos) << not_a_folder.error;
}

TEST(PrimaryNode, ARecoveringPrimaryNeedsNoReferenceData) {
    oeme::test::TempFolder folder{"node_no_reference"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    std::atomic<bool> checked{false};
    NodeHooks hooks;
    hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t) {
        const auto user = core.single_user_report(101);
        ASSERT_TRUE(user.has_value());
        EXPECT_EQ(user->balances.at(15), 1'000);
        EXPECT_NE(core.book(kSpot), nullptr);
        checked.store(true);
    };
    Running again{c, {}, folder.path() / "log2", hooks};
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_TRUE(checked.load());
    const std::string log = text_of(folder.path() / "log2");
    EXPECT_NE(log.find("\"event\":\"recovered\""), std::string::npos) << log;
    EXPECT_EQ(log.find("reference_applied"), std::string::npos) << log;
    EXPECT_EQ(again.stop(), kExitStopped);
}

TEST(PrimaryNode, AFirstStartsRunIsBegunOnlyOnceItsReferenceDataIsAnswered) {
    oeme::test::TempFolder folder{"node_reference_marker"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    const std::filesystem::path marker = run_folder(c, 1) / std::string{kReferencePending};
    {
        Running primary{c, reference(), folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_TRUE(primary.logged("reference_applied", 0ms));
        EXPECT_FALSE(std::filesystem::exists(marker)) << "the reference data was answered";
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    write_text(marker, "a first start applies its reference data\n");
    const FolderState before = folder_state(c);
    ASSERT_TRUE(before.error.empty()) << before.error;
    {
        Running again{c, reference(), folder.path() / "log2"};
        EXPECT_EQ(again.exit(), kExitCannotStart) << text_of(folder.path() / "log2");
    }
    const std::string log = text_of(folder.path() / "log2");
    EXPECT_NE(log.find("did not finish applying its reference data"), std::string::npos) << log;
    EXPECT_NE(log.find(std::string{kReferencePending}), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"recovered\""), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"serving\""), std::string::npos) << log;
    EXPECT_EQ(folder_state(c).hash, before.hash) << "the refused start changed the run";

    std::filesystem::rename(run_folder(c, 1), folder.path() / "data" / "run-1.set-aside");
    Running fresh{c, reference(), folder.path() / "log3"};
    ASSERT_TRUE(fresh.logged("serving")) << text_of(folder.path() / "log3");
    EXPECT_TRUE(fresh.logged("reference_applied", 0ms)) << text_of(folder.path() / "log3");
    EXPECT_FALSE(std::filesystem::exists(marker));
    EXPECT_EQ(fresh.stop(), kExitStopped);
}

TEST(PrimaryNode, AFirstStartWithoutReferenceDataLeavesNoMarker) {
    oeme::test::TempFolder folder{"node_reference_none"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    {
        Running primary{c, {}, folder.path() / "log1"};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_FALSE(std::filesystem::exists(run_folder(c, 1) / std::string{kReferencePending}));
        EXPECT_EQ(primary.stop(), kExitStopped);
    }
    Running again{c, {}, folder.path() / "log2"};
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_TRUE(again.logged("recovered", 0ms));
    EXPECT_EQ(again.stop(), kExitStopped);
}

TEST(PrimaryNode, AReferenceTheCoreRefusesSetsTheRunAsideAndNothingReadsTheCoreItLetGo) {
    oeme::test::TempFolder folder{"node_reference_refused"};
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(folder.path() / "wlog");
    config::NodeConfig p = node_config(folder.path() / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.replication_port = free_port();
    p.witness_address = "127.0.0.1:" + std::to_string(w.witness_port);
    p.metrics_port = free_port();
    config::ReferenceData twice = reference();
    twice.accounts.push_back(config::ReferenceAccounts{.uid = 100, .count = 1});
    {
        Scraper scraper{p.metrics_port};
        Running primary{p, twice, folder.path() / "plog"};
        EXPECT_EQ(primary.exit(), kExitCannotStart) << text_of(folder.path() / "plog");
    }
    const std::string log = text_of(folder.path() / "plog");
    EXPECT_NE(log.find("the reference data was refused"), std::string::npos) << log;
    EXPECT_NE(log.find("\"event\":\"run_set_aside\""), std::string::npos) << log;
    EXPECT_FALSE(std::filesystem::exists(run_folder(p, 1)));
    bool marked = false;
    for (const std::filesystem::directory_entry& entry :
         std::filesystem::directory_iterator{folder.path() / "p"}) {
        if (entry.path().filename().string().starts_with("run-1.refused-")) {
            marked = std::filesystem::exists(entry.path() / std::string{kReferencePending});
        }
    }
    EXPECT_TRUE(marked) << "the run set aside does not say its reference was not all in";
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(StandbyNode, AScrapeAsAStandbyOrAWitnessStopsReadsNothingTheRoleLetGo) {
    oeme::test::TempFolder folder{"node_scrape_stop"};
    auto [p, s] = replicated_pair(folder.path());
    s.metrics_port = free_port();
    Running primary{p, reference(), folder.path() / "plog"};
    ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog");
    {
        Scraper scraper{s.metrics_port};
        Running standby{s, {}, folder.path() / "slog"};
        ASSERT_TRUE(standby.logged("following")) << text_of(folder.path() / "slog");
        ASSERT_TRUE(eventually([&scraper] { return scraper.answered() > 0; }));
        EXPECT_EQ(standby.stop(), kExitStopped);
    }
    EXPECT_EQ(primary.stop(), kExitStopped);

    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder.path() / "w").string();
    w.witness_port = free_port();
    w.metrics_port = free_port();
    Scraper scraper{w.metrics_port};
    Running witness{w, {}, folder.path() / "wlog"};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(folder.path() / "wlog");
    ASSERT_TRUE(eventually([&scraper] { return scraper.answered() > 0; }));
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(PrimaryNode, AnExceptionOnTheServingThreadIsAFailureAndTheStopGoesInOrder) {
    oeme::test::TempFolder folder{"node_serving_throws"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.admin = true;
    NodeHooks hooks;
    hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t) {
        bid_and_cancel(core, 1);
    };
    hooks.stopping = [] { throw std::runtime_error{"the test's own failure"}; };
    {
        Running primary{c, reference(), folder.path() / "log1", hooks};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
        EXPECT_EQ(primary.stop(), kExitFailed) << text_of(folder.path() / "log1");
    }
    const std::string log = text_of(folder.path() / "log1");
    EXPECT_NE(log.find("\"event\":\"failed\",\"why\":\"serving: the test's own failure\""),
              std::string::npos)
        << log;
    EXPECT_EQ(log.find("\"why\":\"at_stop\""), std::string::npos) << "a stop snapshot: " << log;
    EXPECT_EQ(log.find("\"event\":\"stopped\""), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"cannot_start\""), std::string::npos) << log;
    EXPECT_FALSE(std::filesystem::exists(std::filesystem::path{c.journal_dir} / "admin.sock"))
        << "the admin channel was left open";

    std::atomic<bool> checked{false};
    NodeHooks again_hooks;
    again_hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t) {
        const auto kept = core.single_user_report(100);
        const auto cancelled = core.single_user_report(101);
        ASSERT_TRUE(kept.has_value());
        ASSERT_TRUE(cancelled.has_value());
        EXPECT_TRUE(kept->orders.contains(kSpot));
        EXPECT_FALSE(cancelled->orders.contains(kSpot));
        checked.store(true);
    };
    Running again{c, {}, folder.path() / "log2", again_hooks};
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_TRUE(checked.load());
    EXPECT_EQ(again.stop(), kExitStopped);
}

TEST(PrimaryNode, AnExceptionAsItBeginsToServeStopsTheCoreBeforeWhatItCallsGoes) {
    oeme::test::TempFolder folder{"node_serve_throws"};
    config::NodeConfig c = node_config(folder.path() / "data");
    c.admin = true;
    c.metrics_port = free_port();
    NodeHooks hooks;
    hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t) {
        core::OrderCommand bid = gtc(kSpot, 1, 100, core::OrderAction::BID, 10, 1);
        for (std::int64_t id = 1; id <= 64; ++id) {
            bid.order_id = id;
            static_cast<void>(core.submit_client(bid));
        }
        throw std::runtime_error{"thrown as it begins to serve"};
    };
    {
        Scraper scraper{c.metrics_port};
        Running primary{c, reference(), folder.path() / "log1", hooks};
        EXPECT_EQ(primary.exit(), kExitCannotStart) << text_of(folder.path() / "log1");
    }
    const std::string log = text_of(folder.path() / "log1");
    EXPECT_NE(log.find("thrown as it begins to serve"), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"serving\""), std::string::npos) << log;
    EXPECT_FALSE(std::filesystem::exists(std::filesystem::path{c.journal_dir} / "admin.sock"))
        << "the admin channel was left open";

    Running again{c, {}, folder.path() / "log2"};
    ASSERT_TRUE(again.logged("serving")) << text_of(folder.path() / "log2");
    EXPECT_EQ(again.stop(), kExitStopped);
}

TEST(PrimaryNode, NoSnapshotIsBegunBehindAStalledStageAndOneAskedIsRefusedNamingIt) {
    AdminPrimary p{"node_snapshot_stalled", reference()};
    p.c.stall_s = 1;
    p.c.snapshot_interval_s = 2;
    p.c.balance_report_s = 0;
    p.c.futures_mark_ms = 0;
    p.c.tick_ms = 0;
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    const auto snapshots = [&p] {
        const std::string text = p.log_text();
        std::size_t count = 0;
        for (std::size_t at = text.find("\"event\":\"snapshot\","); at != std::string::npos;
             at = text.find("\"event\":\"snapshot\",", at + 1)) {
            ++count;
        }
        return count;
    };
    const std::size_t first = snapshots();
    ASSERT_TRUE(eventually([&] { return snapshots() > first; }, 10s)) << p.log_text();
    static_cast<void>(hold.hold(p.engine()));
    ASSERT_TRUE(p.logged("stage_stalled", 10s)) << p.log_text();
    const std::size_t held_at = snapshots();

    const client::AdminAnswer asked = p.ask({.action = wire::AdminAction::SNAPSHOT});
    EXPECT_EQ(asked.result, kNotServingResult) << asked.text;
    EXPECT_NE(asked.text.find("stage results holds work"), std::string::npos) << asked.text;
    EXPECT_TRUE(eventually([&p] {
        return p.log_text().find(R"("event":"snapshot_skipped","why":"asked","stage":"results")")
               != std::string::npos;
    })) << p.log_text();
    EXPECT_TRUE(eventually(
        [&p] {
            return p.log_text().find(
                       R"("event":"snapshot_skipped","why":"scheduled","stage":"results")")
                   != std::string::npos;
        },
        10s))
        << p.log_text();
    EXPECT_EQ(snapshots(), held_at) << "a snapshot was taken behind the held stage";

    hold.let_go();
    ASSERT_TRUE(p.logged("stage_moving")) << p.log_text();
    const client::AdminAnswer taken = p.ask({.action = wire::AdminAction::SNAPSHOT});
    EXPECT_EQ(taken.result, kTaken) << taken.text;
    EXPECT_EQ(p.stop(), kExitStopped);
}

TEST(PrimaryNode, AStalledStageHoldsNeitherAReportNorTheStop) {
    AdminPrimary p{"node_report_stalled", reference()};
    p.c.stall_s = 1;
    p.c.stop_drain_s = 1;
    p.c.balance_report_s = 1;
    ResultsHold hold{p};
    ASSERT_TRUE(p.start());
    static_cast<void>(hold.hold(p.engine()));

    const auto asked_at = std::chrono::steady_clock::now();
    const client::AdminAnswer balance = p.ask({.action = wire::AdminAction::BALANCE, .uid = 0});
    const auto took = std::chrono::steady_clock::now() - asked_at;
    EXPECT_EQ(balance.result, kNotServingResult) << balance.text;
    EXPECT_NE(balance.text.find("did not answer"), std::string::npos) << balance.text;
    EXPECT_LT(took, 10s) << "the report waited past node.stop_drain_s";

    std::this_thread::sleep_for(2s);
    p.signal_stop();
    EXPECT_TRUE(p.logged("stopping", 10s)) << p.log_text();
    EXPECT_TRUE(p.logged("stop_stalled", 10s)) << p.log_text();
    hold.let_go();
    EXPECT_EQ(p.stop(), kExitFailed) << p.log_text();
}

TEST(WriteProgress, TicksWhileItsSnapshotsFilesChangeAndNotForAnotherOrAStillOne) {
    oeme::test::TempFolder folder{"node_write_progress"};
    std::atomic<int> ticks{0};
    const auto append = [](const std::filesystem::path& file, std::size_t bytes) {
        std::ofstream{file, std::ios::app | std::ios::binary} << std::string(bytes, 'x');
    };
    const auto step = WriteProgress::kLook + 300ms;
    {
        const WriteProgress progress{folder.path(), 7, [&ticks] { ticks.fetch_add(1); }};
        for (int i = 0; i < 3; ++i) {
            append(folder.path() / "oeme_71_RE0.snapshot", 1'000);
            append(folder.path() / "oeme_17_RE0.snapshot", 1'000);
            std::this_thread::sleep_for(step);
        }
        EXPECT_EQ(ticks.load(), 0) << "another snapshot's files moved the mark";
        const std::filesystem::path scratch = folder.path() / "oeme_7_RE0.snapshot.1-0.tmp";
        for (int i = 0; i < 3; ++i) {
            append(scratch, 1'000);
            std::this_thread::sleep_for(step);
        }
        EXPECT_GE(ticks.load(), 2) << "the write grew three times, a look apart";
        const int written = ticks.load();
        std::this_thread::sleep_for(3 * WriteProgress::kLook);
        EXPECT_EQ(ticks.load(), written) << "a write that does not move still moved the mark";
    }
    const int before = ticks.load();
    {
        const WriteProgress nowhere{folder.path() / "absent", 7, [&ticks] { ticks.fetch_add(1); }};
        std::this_thread::sleep_for(step);
    }
    EXPECT_EQ(ticks.load(), before);
    const WriteProgress idle{folder.path(), 7, {}};
}

#if OEME_FAILPOINTS

// The parent holds no node, so no thread, when it forks.

TEST(NodeFolderDeathTest, APrimaryKilledAsItStoresASnapshotComesBackToTheStateItHeld) {
    for (const char* point : {"snapshot.open", "snapshot.write"}) {
        const FailpointsCleared cleared;
        oeme::test::TempFolder folder{"node_snapshot_kill"};
        config::NodeConfig c = node_config(folder.path() / "data");
        c.admin = true;
        {
            NodeHooks hooks;
            hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t) {
                bid_and_cancel(core, 1);
            };
            Running primary{c, reference(), folder.path() / "log1", hooks};
            ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "log1");
            EXPECT_EQ(primary.stop(), kExitStopped);
        }
        const FolderState before = folder_state(c);
        ASSERT_TRUE(before.error.empty()) << point << ": " << before.error;

        EXPECT_EXIT(([&] {
                        Running primary{c, reference(), folder.path() / "log2"};
                        if (primary.logged("serving")) {
                            core::failpoint::set(point, core::failpoint::Action::KILL);
                            std::string error;
                            static_cast<void>(client::ask_admin(
                                c.journal_dir + "/admin.sock",
                                wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT}, {}, 10s,
                                error));
                        }
                        std::exit(0);
                    }()),
                    ::testing::KilledBySignal(SIGKILL), "")
            << point;
        const FolderState killed = folder_state(c);
        ASSERT_TRUE(killed.error.empty()) << point << ": " << killed.error;
        EXPECT_EQ(killed.hash, before.hash) << point;

        std::atomic<bool> checked{false};
        NodeHooks hooks;
        hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t) {
            const auto kept = core.single_user_report(100);
            const auto cancelled = core.single_user_report(101);
            ASSERT_TRUE(kept.has_value());
            ASSERT_TRUE(cancelled.has_value());
            EXPECT_TRUE(kept->orders.contains(kSpot));
            EXPECT_FALSE(cancelled->orders.contains(kSpot));
            checked.store(true);
        };
        {
            Running again{c, reference(), folder.path() / "log3", hooks};
            ASSERT_TRUE(again.logged("serving"))
                << point << ": " << text_of(folder.path() / "log3");
            EXPECT_TRUE(checked.load()) << point;
            std::string error;
            const std::optional<client::AdminAnswer> taken = client::ask_admin(
                c.journal_dir + "/admin.sock",
                wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT}, {}, 10s, error);
            ASSERT_TRUE(taken.has_value()) << point << ": " << error;
            EXPECT_EQ(taken->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
                << point << ": " << taken->text;
            EXPECT_EQ(again.stop(), kExitStopped) << point;
        }
        const FolderState after = folder_state(c);
        ASSERT_TRUE(after.error.empty()) << point << ": " << after.error;
        EXPECT_EQ(after.hash, before.hash) << point;
    }
}

TEST(NodeFolderDeathTest, AStandbyKilledAsItInstallsItsSeedIsSeededAgainAndWhole) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"node_seed_kill"};
    Pair pair = replicated_pair(folder.path());
    pair.p.admin = true;
    EXPECT_EXIT(
        ([&] {
            NodeHooks hooks;
            hooks.serving = [](core::PipelinedExchangeCore& core, std::uint64_t) {
                bid_and_cancel(core, 1);
            };
            Running primary{pair.p, reference(), folder.path() / "plog1", hooks};
            std::string error;
            if (primary.logged("serving")
                && client::ask_admin(pair.p.journal_dir + "/admin.sock",
                                     wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT}, {},
                                     10s, error)
                       .has_value()) {
                core::failpoint::set("snapshot.install", core::failpoint::Action::KILL);
                Running standby{pair.s, {}, folder.path() / "slog1"};
                static_cast<void>(standby.logged("seeded"));
            }
            std::exit(0);
        }()),
        ::testing::KilledBySignal(SIGKILL), "");
    const std::filesystem::path standby_dir{pair.s.journal_dir};
    EXPECT_FALSE(read_node_state(standby_dir / "node.state").has_value())
        << "killed before its state was written, the standby holds no run";

    pair.p.replication_restart_wait_s = 0;
    pair.p.replication_restart_alone = true;
    std::atomic<bool> checked{false};
    NodeHooks hooks;
    hooks.serving = [&checked](core::PipelinedExchangeCore& core, std::uint64_t) {
        const auto kept = core.single_user_report(100);
        ASSERT_TRUE(kept.has_value());
        EXPECT_TRUE(kept->orders.contains(kSpot));
        checked.store(true);
    };
    {
        Running primary{pair.p, {}, folder.path() / "plog2", hooks};
        ASSERT_TRUE(primary.logged("serving")) << text_of(folder.path() / "plog2");
        EXPECT_TRUE(checked.load());
        std::string error;
        const std::optional<client::AdminAnswer> taken = client::ask_admin(
            pair.p.journal_dir + "/admin.sock",
            wire::AdminRequest{.action = wire::AdminAction::SNAPSHOT}, {}, 10s, error);
        ASSERT_TRUE(taken.has_value()) << error;
        Running standby{pair.s, {}, folder.path() / "slog2"};
        ASSERT_TRUE(standby.logged("seeded")) << text_of(folder.path() / "slog2");
        ASSERT_TRUE(primary.logged("standby_whole")) << text_of(folder.path() / "plog2");
        EXPECT_EQ(primary.stop(), kExitStopped);
        ASSERT_TRUE(standby.logged("primary_lost"));
        EXPECT_EQ(standby.stop(), kExitStopped);
    }
    const FolderState mine = folder_state(pair.p);
    const FolderState copy = folder_state(pair.s);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(copy.hash, mine.hash);
    EXPECT_FALSE(std::filesystem::exists(standby_dir / "seeding"))
        << "the seed the kill left is not left beside the run";
}

TEST(NodeFolderDeathTest, AFirstStartKilledAsItJournalsItsReferenceDataIsNotRecovered) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"node_reference_kill"};
    const config::NodeConfig c = node_config(folder.path() / "data");
    EXPECT_EXIT(([&] {
                    core::failpoint::set("journal.sync", core::failpoint::Action::KILL);
                    Running primary{c, reference(), folder.path() / "log1"};
                    static_cast<void>(primary.logged("serving"));
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    {
        core::FileSnapshotStorage store{run_folder(c, 1), c.name};
        ASSERT_FALSE(store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0).empty())
            << "killed before snapshot 0: not the case under test";
    }
    ASSERT_TRUE(std::filesystem::exists(run_folder(c, 1) / std::string{kReferencePending}));
    EXPECT_FALSE(first_start(c).first) << "a run with snapshot 0 is not a first start";
    {
        Running again{c, reference(), folder.path() / "log2"};
        EXPECT_EQ(again.exit(), kExitCannotStart) << text_of(folder.path() / "log2");
    }
    const std::string log = text_of(folder.path() / "log2");
    EXPECT_NE(log.find("did not finish applying its reference data"), std::string::npos) << log;
    EXPECT_EQ(log.find("\"event\":\"serving\""), std::string::npos) << log;
}

#endif

} // namespace
} // namespace oeme::app
