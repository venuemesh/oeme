// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"

#include "support/futures_scenario.hpp"
#include "support/ports.hpp"
#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>

namespace oeme::app {
namespace {

using namespace std::chrono_literals;
using Running = oeme::test::RunningNode;
namespace futures = oeme::test::futures;

constexpr std::chrono::milliseconds kWait{30'000};

config::ReferenceData reference() {
    config::ReferenceData data;
    config::ReferenceSymbol symbol;
    symbol.spec = futures::spec();
    data.symbols.push_back(symbol);
    return data;
}

config::NodeConfig node_config(const std::filesystem::path& dir) {
    config::NodeConfig c;
    c.core = futures::core_config();
    c.pipeline.matching_shards = 2;
    c.pipeline.journaling_enabled = true;
    c.pipeline.group_commit = true;
    c.pipeline.ring_buffer_size = 1'024;
    c.pipeline.msgs_in_group_limit = 64;
    c.journal_dir = dir.string();
    c.snapshot_interval_s = 0;
    c.balance_report_s = 0;
    c.replication_probe_s = 0;
    c.futures_mark_ms = 0;
    c.tick_ms = 0;
    return c;
}

std::string text_of(const std::filesystem::path& file) {
    std::ifstream in{file};
    std::stringstream text;
    text << in.rdbuf();
    return text.str();
}

std::size_t count_of(const std::filesystem::path& file, std::string_view event) {
    const std::string text = text_of(file);
    const std::string needle = "\"event\":\"" + std::string{event} + "\"";
    std::size_t n = 0;
    for (std::size_t at = text.find(needle); at != std::string::npos;
         at = text.find(needle, at + needle.size())) {
        ++n;
    }
    return n;
}

struct Served {
    std::atomic<core::PipelinedExchangeCore*> at{nullptr};
    std::atomic<std::uint64_t> epoch{0};
};

NodeHooks hooks_of(Served& served) {
    NodeHooks hooks;
    hooks.serving = [&served](core::PipelinedExchangeCore& serving_core, std::uint64_t epoch) {
        served.epoch.store(epoch);
        served.at.store(&serving_core);
    };
    return hooks;
}

core::PipelinedExchangeCore* serving_at(const Served& served, std::uint64_t epoch) {
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (std::chrono::steady_clock::now() < deadline) {
        if (served.epoch.load() >= epoch && served.at.load() != nullptr) {
            return served.at.load();
        }
        std::this_thread::sleep_for(5ms);
    }
    return nullptr;
}

bool standby_whole(const core::PipelinedExchangeCore& primary) {
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (std::chrono::steady_clock::now() < deadline) {
        const core::Replicator* replicator = primary.replicator();
        if (replicator != nullptr && replicator->connected() && !replicator->degraded()) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

struct Reference {
    futures::MarginState before;
    futures::MarginState at;
    futures::MarginState end;
};

void uninterrupted(const std::filesystem::path& folder, Reference& out) {
    Served served;
    Running node{node_config(folder / "u"), reference(), folder / "ulog", hooks_of(served)};
    core::PipelinedExchangeCore* const u = serving_at(served, 1);
    ASSERT_NE(u, nullptr) << text_of(folder / "ulog");
    ASSERT_TRUE(futures::run(*u, futures::setup()));
    ASSERT_TRUE(futures::run(*u, futures::before_liquidation()));
    out.before = futures::margin_state(*u);
    ASSERT_TRUE(futures::run(*u, {futures::liquidation()}));
    out.at = futures::margin_state(*u);
    ASSERT_TRUE(futures::run(*u, futures::after_liquidation()));
    out.end = futures::margin_state(*u);
    EXPECT_EQ(node.stop(), kExitStopped);

    ASSERT_TRUE(out.before.read && out.at.read && out.end.read);
    ASSERT_TRUE(out.before.candidate(futures::kDebtor))
        << "the mark did not take 700 under its maintenance";
    ASSERT_LT(out.at.open_volume(futures::kDebtor), out.before.open_volume(futures::kDebtor))
        << "nothing was liquidated";
    ASSERT_GT(out.at.fund(), futures::kFund) << "no liquidation fee reached the fund";
}

void failover(const std::filesystem::path& folder, const Reference& expected, bool liquidated) {
    config::NodeConfig p = node_config(folder / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    // Long enough that a loaded host never answers alone.
    p.pipeline.replica_loss_timeout = 5s;
    p.replication_port = oeme::test::reserve_port();
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder / "s").string();
    s.replication_port = oeme::test::reserve_port();
    s.standby_of = "127.0.0.1:" + std::to_string(p.replication_port);
    const auto plog = folder / "plog";
    const auto slog = folder / "slog";

    Served on_primary;
    Served on_standby;
    auto primary = std::make_unique<Running>(p, reference(), plog, hooks_of(on_primary));
    Running standby{s, {}, slog, hooks_of(on_standby)};
    core::PipelinedExchangeCore* pc = serving_at(on_primary, 1);
    ASSERT_NE(pc, nullptr) << text_of(plog);
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(standby_whole(*pc));
    const std::size_t alone_before = count_of(plog, "answering_alone");

    ASSERT_TRUE(futures::run(*pc, futures::setup()));
    ASSERT_TRUE(futures::run(*pc, futures::before_liquidation()));
    futures::MarginState left;
    if (liquidated) {
        ASSERT_TRUE(futures::run(*pc, {futures::liquidation()}));
        left = futures::margin_state(*pc);
        ASSERT_NO_FATAL_FAILURE(futures::expect_same(expected.at, left, "the primary"));
    } else {
        left = futures::margin_state(*pc);
        ASSERT_NO_FATAL_FAILURE(futures::expect_same(expected.before, left, "the primary"));
    }
    ASSERT_TRUE(standby_whole(*pc));
    ASSERT_EQ(count_of(plog, "answering_alone"), alone_before) << text_of(plog);
    pc = nullptr;
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();

    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(slog);
    standby.signals().promote.store(true);
    core::PipelinedExchangeCore* const sc = serving_at(on_standby, 2);
    ASSERT_NE(sc, nullptr) << text_of(slog);
    EXPECT_EQ(standby.node().epoch(), 2U);

    const futures::MarginState taken = futures::margin_state(*sc);
    ASSERT_NO_FATAL_FAILURE(futures::expect_same(left, taken, "promoted"));
    if (!liquidated) {
        EXPECT_TRUE(taken.candidate(futures::kDebtor)) << "the account owed a liquidation is lost";
        ASSERT_TRUE(futures::run(*sc, {futures::liquidation()}));
        ASSERT_NO_FATAL_FAILURE(futures::expect_same(expected.at, futures::margin_state(*sc),
                                                     "liquidated on the promoted node"));
    }
    ASSERT_TRUE(futures::run(*sc, futures::after_liquidation()));
    ASSERT_NO_FATAL_FAILURE(
        futures::expect_same(expected.end, futures::margin_state(*sc), "at the end"));
    EXPECT_EQ(standby.stop(), kExitStopped);
}

TEST(FuturesFailover, ALiquidationTheOldPrimaryAnsweredIsOnThePromotedNodeOnce) {
    oeme::test::TempFolder folder{"futures_failover_liquidated"};
    Reference expected;
    ASSERT_NO_FATAL_FAILURE(uninterrupted(folder.path(), expected));
    ASSERT_NO_FATAL_FAILURE(failover(folder.path(), expected, true));
}

TEST(FuturesFailover, AnAccountTheOldPrimaryNeverLiquidatedIsStillOwedOneOnThePromotedNode) {
    oeme::test::TempFolder folder{"futures_failover_owed"};
    Reference expected;
    ASSERT_NO_FATAL_FAILURE(uninterrupted(folder.path(), expected));
    ASSERT_NO_FATAL_FAILURE(failover(folder.path(), expected, false));
}

} // namespace
} // namespace oeme::app
