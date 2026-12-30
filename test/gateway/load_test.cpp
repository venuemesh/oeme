// SPDX-License-Identifier: Apache-2.0

#include "load.hpp"

#include "oeme/config/config_file.hpp"
#include "oeme/config/reference.hpp"

#include "support/ports.hpp"
#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::bench::load {
namespace {

std::uint16_t free_port() {
    return oeme::test::reserve_port();
}

Options options_for(const test::TempFolder& folder) {
    const std::string scenario = std::string{OEME_BENCH_SCENARIOS} + "/e2e.toml";
    const std::string journal = "journal.dir=" + (folder.path() / "journal").string();
    const std::vector<std::string_view> args{"--scenario", scenario,
                                             "--set",      "workload.users=12",
                                             "--set",      "workload.symbols=6",
                                             "--set",      "workload.depth_scale=0.05",
                                             "--set",      "run.rate=4000",
                                             "--set",      "run.duration=1",
                                             "--set",      "pipeline.wait_strategy=BLOCKING",
                                             "--set",      journal};
    ParsedOptions parsed = parse_options(args);
    EXPECT_TRUE(parsed.errors.empty()) << (parsed.errors.empty() ? "" : parsed.errors.front());
    return parsed.options;
}

TEST(Load, APreparedNodeAnswersTheWholeStreamThroughItsGateway) {
    test::TempFolder folder{"load"};
    Options options = options_for(folder);
    ASSERT_EQ(options.scenario_runner, kRunner);

    LoadArgs prepared;
    prepared.mode = "prepare";
    prepared.folder = (folder.path() / "e2e").string();
    prepared.gateway_port = free_port();
    ASSERT_EQ(prepare(options, prepared), 0);
    const auto sessions = folder.path() / "e2e" / "sessions";
    const auto perms = std::filesystem::status(sessions).permissions();
    EXPECT_EQ(perms & (std::filesystem::perms::group_all | std::filesystem::perms::others_all),
              std::filesystem::perms::none);

    const config::LoadedConfig node = config::load_config(folder.path() / "e2e" / "node.toml");
    ASSERT_TRUE(node.ok()) << node.errors.front();
    EXPECT_EQ(node.config.gateway_port, prepared.gateway_port);
    EXPECT_EQ(node.config.pipeline.matching_shards, 4);
    const config::LoadedReference reference = config::load_reference(node.config.reference);
    ASSERT_TRUE(reference.ok()) << reference.errors.front();
    EXPECT_EQ(reference.data.symbols.size(), 6U);
    ASSERT_EQ(reference.data.accounts.size(), 1U);
    EXPECT_EQ(reference.data.accounts.front().count, 12);
    bool moved = false;
    for (const config::ReferenceSymbol& symbol : reference.data.symbols) {
        moved = moved || symbol.shard >= 0;
    }
    EXPECT_TRUE(moved);

    test::RunningNode running{node.config, reference.data, folder.path() / "node.log"};
    ASSERT_TRUE(running.logged("gateway_listening"));

    options.criteria = {Criterion{.measure = "unanswered", .at_least = {}, .at_most = 0.0},
                        Criterion{.measure = "gateway_refused", .at_least = {}, .at_most = 0.0},
                        Criterion{.measure = "disconnects", .at_least = {}, .at_most = 0.0}};
    LoadArgs run_args;
    run_args.mode = "run";
    run_args.host = "127.0.0.1";
    run_args.port = running.node().gateway_port();
    run_args.sessions = sessions.string();
    run_args.warmup_s = 1;
    LoadReport report;
    EXPECT_EQ(run(options, run_args, &report), 0);
    EXPECT_TRUE(report.passed);
    EXPECT_EQ(report.values["commands"], 4'000.0);
    EXPECT_EQ(report.values["unanswered"], 0.0);
    EXPECT_GT(report.values["answers.PLACE_ORDER.SUCCESS"], 0.0);
    EXPECT_GT(report.values["answers.CANCEL_ORDER.SUCCESS"], 0.0);
    EXPECT_GT(report.values["answers.MOVE_ORDER.SUCCESS"], 0.0);
    EXPECT_GT(report.values["latency_p50_us"], 0.0);
    double gone = 0;
    for (const auto& [name, value] : report.values) {
        if (!name.starts_with("answers.") || name.ends_with(".SUCCESS")) {
            continue;
        }
        const bool may_be_gone = name == "answers.CANCEL_ORDER.MATCHING_UNKNOWN_ORDER_ID"
                                 || name == "answers.MOVE_ORDER.MATCHING_UNKNOWN_ORDER_ID";
        EXPECT_TRUE(may_be_gone) << name << " " << value;
        gone += value;
    }
    EXPECT_LE(gone, 0.01 * report.values["commands"]);
    EXPECT_EQ(running.stop(), 0);
}

TEST(Load, ASessionDroppedByARestartIsTakenBackAndNothingGoesUnanswered) {
    test::TempFolder folder{"load-restart"};
    Options options = options_for(folder);
    options.duration = 4;
    LoadArgs prepared;
    prepared.mode = "prepare";
    prepared.folder = (folder.path() / "e2e").string();
    prepared.gateway_port = free_port();
    ASSERT_EQ(prepare(options, prepared), 0);
    const config::LoadedConfig node = config::load_config(folder.path() / "e2e" / "node.toml");
    ASSERT_TRUE(node.ok()) << node.errors.front();
    const config::LoadedReference reference = config::load_reference(node.config.reference);
    ASSERT_TRUE(reference.ok()) << reference.errors.front();

    auto running = std::make_unique<test::RunningNode>(node.config, reference.data,
                                                       folder.path() / "node.log");
    ASSERT_TRUE(running->logged("gateway_listening"));
    options.criteria = {};
    LoadArgs run_args;
    run_args.mode = "run";
    run_args.host = "127.0.0.1";
    run_args.port = prepared.gateway_port;
    run_args.sessions = (folder.path() / "e2e" / "sessions").string();
    run_args.warmup_s = 1;
    run_args.reconnect_s = 30;
    LoadReport report;
    std::thread load{[&] { static_cast<void>(run(options, run_args, &report)); }};
    std::this_thread::sleep_for(std::chrono::milliseconds{2'000});
    EXPECT_EQ(running->stop(), 0);
    running.reset();
    std::this_thread::sleep_for(std::chrono::milliseconds{300});
    running = std::make_unique<test::RunningNode>(node.config, reference.data,
                                                  folder.path() / "node-2.log");
    load.join();

    EXPECT_EQ(report.values["commands"], 16'000.0);
    EXPECT_EQ(report.values["unanswered"], 0.0);
    EXPECT_EQ(report.values["sessions_given_up"], 0.0);
    EXPECT_EQ(report.values["stray_answers"], 0.0);
    EXPECT_EQ(report.values["skipped"], 0.0);
    EXPECT_LT(report.values["answered_twice"], 0.05 * report.values["commands"]);
    EXPECT_GE(report.values["reconnects"], 12.0);
    EXPECT_GT(report.values["outage_ms"], 100.0);
    double answers = 0;
    for (const auto& [name, value] : report.values) {
        if (name.starts_with("answers.")) {
            answers += value;
        }
        if (!name.starts_with("answers.") || name.ends_with(".SUCCESS")) {
            continue;
        }
        const bool explained = name.ends_with(".SESSION_DUPLICATE_OUTCOME_UNKNOWN")
                               || name == "answers.CANCEL_ORDER.MATCHING_UNKNOWN_ORDER_ID"
                               || name == "answers.MOVE_ORDER.MATCHING_UNKNOWN_ORDER_ID";
        EXPECT_TRUE(explained) << name << " " << value;
    }
    EXPECT_EQ(answers, report.values["commands"] + 4'000.0);
    EXPECT_TRUE(report.passed);
    EXPECT_EQ(running->stop(), 0);
}

TEST(Load, ItsFlagsAreTakenAndTheRestLeftToTheBenchmark) {
    const char* argv[] = {"oeme-load", "run", "--gateway",  "host:9600", "--sessions", "s",
                          "--rate",    "5",   "--warmup-s", "3",         "--json",     "out.json"};
    LoadArgs args;
    ASSERT_TRUE(read_args(12, const_cast<char**>(argv), args));
    EXPECT_EQ(args.mode, "run");
    EXPECT_EQ(args.host, "host");
    EXPECT_EQ(args.port, 9'600);
    EXPECT_EQ(args.sessions, "s");
    EXPECT_EQ(args.warmup_s, 3);
    EXPECT_EQ(args.json, "out.json");
    EXPECT_EQ(args.bench, (std::vector<std::string>{"--rate", "5"}));

    EXPECT_TRUE(args.more.empty());

    const char* bad[] = {"oeme-load", "run", "--gateway", "no-port"};
    LoadArgs refused;
    EXPECT_FALSE(read_args(4, const_cast<char**>(bad), refused));

    const char* two[] = {"oeme-load", "run", "--gateway", "a:1,b:2,c:3", "--reconnect-s", "9"};
    LoadArgs pair;
    ASSERT_TRUE(read_args(6, const_cast<char**>(two), pair));
    EXPECT_EQ(pair.host, "a");
    EXPECT_EQ(pair.port, 1);
    EXPECT_EQ(pair.more, (std::vector<std::pair<std::string, std::uint16_t>>{{"b", 2}, {"c", 3}}));
    EXPECT_EQ(pair.reconnect_s, 9);
    const char* half[] = {"oeme-load", "run", "--gateway", "a:1,b"};
    EXPECT_FALSE(read_args(4, const_cast<char**>(half), refused));
}

} // namespace
} // namespace oeme::bench::load
