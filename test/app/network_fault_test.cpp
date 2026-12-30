// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"
#include "oeme/app/witness.hpp"

#include "oeme/client/client.hpp"

#include "oeme/core/node/standby.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"

#include "support/fault_proxy.hpp"
#include "support/ports.hpp"
#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

namespace oeme::app {
namespace {

using namespace std::chrono_literals;
using core::OrderCommandType;
using oeme::test::FaultProxy;
using Running = oeme::test::RunningNode;
using Way = FaultProxy::Way;
using Cut = FaultProxy::Cut;

constexpr std::chrono::milliseconds kWait{30'000};

constexpr std::int32_t kSpot = 240;
constexpr std::int32_t kBase = 11;
constexpr std::int32_t kQuote = 15;

config::ReferenceData reference() {
    config::ReferenceData data;
    config::ReferenceSymbol spot;
    spot.spec = core::CoreSymbolSpecification{.base_scale_k = 1,
                                              .quote_scale_k = 1,
                                              .taker_fee = 2,
                                              .maker_fee = 1,
                                              .symbol_id = kSpot,
                                              .base_currency = kBase,
                                              .quote_currency = kQuote};
    data.symbols.push_back(spot);
    data.accounts.push_back(config::ReferenceAccounts{.uid = 100, .count = 4});
    for (const std::int32_t currency : {kBase, kQuote}) {
        data.deposits.push_back(config::ReferenceDeposit{
            .uid = 100, .count = 4, .currency = currency, .amount = 1'000'000});
    }
    return data;
}

std::uint16_t free_port() {
    return oeme::test::reserve_port();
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
    c.balance_report_s = 0;
    c.replication_probe_s = 0;
    c.futures_mark_ms = 0;
    return c;
}

config::NodeConfig primary_config(const std::filesystem::path& folder) {
    config::NodeConfig p = node_config(folder / "p");
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.replication_port = free_port();
    return p;
}

config::NodeConfig standby_config(const config::NodeConfig& p,
                                  const std::filesystem::path& folder,
                                  std::uint16_t port) {
    config::NodeConfig s = p;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder / "s").string();
    s.replication_port = free_port();
    s.standby_of = "127.0.0.1:" + std::to_string(port);
    return s;
}

config::NodeConfig witness_config(const std::filesystem::path& folder) {
    config::NodeConfig w;
    w.role = "WITNESS";
    w.journal_dir = (folder / "w").string();
    w.witness_port = free_port();
    w.witness_connections_per_address = 1'000;
    return w;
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
    std::size_t count = 0;
    for (std::size_t at = text.find(needle); at != std::string::npos;
         at = text.find(needle, at + 1)) {
        ++count;
    }
    return count;
}

template <class Done>
bool eventually(Done done, std::chrono::milliseconds wait = kWait) {
    const auto deadline = std::chrono::steady_clock::now() + wait;
    while (true) {
        if (done()) {
            return true;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(10ms);
    }
}

bool counts(const std::filesystem::path& file,
            std::string_view event,
            std::size_t least,
            std::chrono::milliseconds wait = kWait) {
    return eventually([&] { return count_of(file, event) >= least; }, wait);
}

bool logged_with(const std::filesystem::path& file,
                 std::string_view event,
                 std::initializer_list<std::string_view> parts,
                 std::chrono::milliseconds wait = kWait) {
    const std::string needle = "\"event\":\"" + std::string{event} + "\"";
    return eventually(
        [&] {
            std::ifstream in{file};
            for (std::string line; std::getline(in, line);) {
                if (line.find(needle) != std::string::npos
                    && std::ranges::all_of(parts, [&line](std::string_view part) {
                           return line.find(part) != std::string::npos;
                       })) {
                    return true;
                }
            }
            return false;
        },
        wait);
}

std::optional<std::string> line_of(const std::filesystem::path& file,
                                   std::string_view event,
                                   std::initializer_list<std::string_view> parts) {
    const std::string needle = "\"event\":\"" + std::string{event} + "\"";
    std::ifstream in{file};
    for (std::string line; std::getline(in, line);) {
        if (line.find(needle) != std::string::npos
            && std::ranges::all_of(parts, [&line](std::string_view part) {
                   return line.find(part) != std::string::npos;
               })) {
            return line;
        }
    }
    return std::nullopt;
}

std::int64_t number_in(const std::string& line, std::string_view field) {
    const std::string key = "\"" + std::string{field} + "\":";
    const std::size_t at = line.find(key);
    if (at == std::string::npos) {
        return -2;
    }
    return std::stoll(line.substr(at + key.size()));
}

core::OrderCommand bid(std::int64_t uid, std::int64_t order_id, std::int64_t price) {
    core::OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.action = core::OrderAction::BID;
    cmd.order_type = core::OrderType::GTC;
    cmd.symbol = kSpot;
    cmd.uid = uid;
    cmd.order_id = order_id;
    cmd.price = price;
    cmd.reserve_bid_price = price;
    cmd.size = 1;
    return cmd;
}

void place_and_cancel(core::PipelinedExchangeCore& serving,
                      std::int64_t first,
                      std::int64_t pairs) {
    std::int64_t last = -1;
    for (std::int64_t i = 0; i < pairs; ++i) {
        static_cast<void>(serving.submit_client(bid(100, first + i, 10)));
        core::OrderCommand cancel{};
        cancel.command = OrderCommandType::CANCEL_ORDER;
        cancel.symbol = kSpot;
        cancel.uid = 100;
        cancel.order_id = first + i;
        last = serving.submit_client(cancel);
    }
    EXPECT_GE(last, 0);
    EXPECT_TRUE(serving.await(last));
}

bool standby_whole(const core::PipelinedExchangeCore& serving) {
    return eventually([&] {
        const core::Replicator* replicator = serving.replicator();
        return replicator != nullptr && replicator->connected() && !replicator->degraded();
    });
}

void expect_same_state(const config::NodeConfig& p, const config::NodeConfig& s) {
    const FolderState mine = folder_state(p);
    const FolderState copy = folder_state(s);
    ASSERT_TRUE(mine.error.empty()) << mine.error;
    ASSERT_TRUE(copy.error.empty()) << copy.error;
    EXPECT_EQ(copy.epoch, mine.epoch);
    EXPECT_NE(mine.hash, 0U);
    EXPECT_EQ(copy.hash, mine.hash);
    EXPECT_EQ(copy.sequence, mine.sequence);
}

bool witness_says_whole(const std::string& where) {
    WitnessClient asker{where};
    return eventually([&asker] {
        const std::optional<WitnessMessage> said = asker.ask(Ask::QUERY, 9, 0, 0, 1s);
        return said.has_value() && said->applied == 1;
    });
}

/// Declared after the primary, so it goes first: a cut-off primary's stop would otherwise hang.
class ResumeAtExit {
public:
    explicit ResumeAtExit(FaultProxy& proxy) : proxy_{&proxy} {}
    ~ResumeAtExit() { proxy_->resume(); }
    ResumeAtExit(const ResumeAtExit&) = delete;
    ResumeAtExit& operator=(const ResumeAtExit&) = delete;

private:
    FaultProxy* proxy_;
};

class AtExit {
public:
    explicit AtExit(std::function<void()> what) : what_{std::move(what)} {}
    ~AtExit() { what_(); }
    AtExit(const AtExit&) = delete;
    AtExit& operator=(const AtExit&) = delete;

private:
    std::function<void()> what_;
};

class StallAt {
public:
    explicit StallAt(std::int64_t order) : order_{order} {}
    ~StallAt() { release(); }
    StallAt(const StallAt&) = delete;
    StallAt& operator=(const StallAt&) = delete;

    /// Released when it goes: declared after the node, so that the node's stop is not held.
    class Release {
    public:
        explicit Release(StallAt& stall) : stall_{&stall} {}
        ~Release() { stall_->release(); }
        Release(const Release&) = delete;
        Release& operator=(const Release&) = delete;

    private:
        StallAt* stall_;
    };

    void hook(NodeHooks& hooks) {
        hooks.results = [this](const core::OrderCommand& cmd, const core::EventPoolView&) {
            if (cmd.command != OrderCommandType::PLACE_ORDER) {
                return;
            }
            if (cmd.order_id == watched_.load()
                && (cmd.result_code == core::CommandResultCode::SUCCESS
                    || cmd.result_code == core::CommandResultCode::ACCEPTED)) {
                watched_answered_.store(true);
            }
            if (cmd.order_id != order_) {
                return;
            }
            held_.store(true);
            const auto until = std::chrono::steady_clock::now() + kWait;
            while (!released_.load() && std::chrono::steady_clock::now() < until) {
                std::this_thread::sleep_for(1ms);
            }
        };
    }
    [[nodiscard]] bool await_held() const {
        return eventually([this] { return held_.load(); });
    }
    void release() { released_.store(true); }
    void watch(std::int64_t order) { watched_.store(order); }
    [[nodiscard]] bool watched_answered() const { return watched_answered_.load(); }

private:
    std::int64_t order_;
    std::atomic<bool> held_{false};
    std::atomic<bool> released_{false};
    std::atomic<std::int64_t> watched_{-1};
    std::atomic<bool> watched_answered_{false};
};

std::optional<std::pair<std::uint64_t, std::uint32_t>> witness_holds(const std::string& where) {
    WitnessClient asker{where};
    const std::optional<WitnessMessage> said = asker.ask(Ask::QUERY, 9, 0, 0, 1s);
    if (!said.has_value()) {
        return std::nullopt;
    }
    return std::pair{said->epoch, said->node};
}

TEST(ReplicationLinkFault, AStallShorterThanTheSilenceAndTheLossTimeoutChangesNothing) {
    oeme::test::TempFolder folder{"fault_short_stall"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    config::NodeConfig p = primary_config(folder.path());
    p.pipeline.replica_loss_timeout = 2s;
    FaultProxy relay{"127.0.0.1", p.replication_port};
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.standby_silence_ms = 2'000;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 20);
    ASSERT_TRUE(standby_whole(*served));
    const std::size_t accepted_before = relay.accepted();
    const std::size_t connected_before = count_of(slog, "primary_connected");
    const std::size_t alone_before = count_of(plog, "answering_alone");
    const std::size_t lost_before = count_of(plog, "standby_lost");

    relay.stall();
    const std::int64_t held = served->submit_client(bid(101, 100, 10));
    ASSERT_GE(held, 0);
    EXPECT_FALSE(served->await_for(held, 300ms)) << "answered before the standby held it";
    relay.resume();
    EXPECT_TRUE(served->await_for(held, kWait));
    place_and_cancel(*served, 200, 20);
    ASSERT_TRUE(standby_whole(*served));

    EXPECT_EQ(relay.accepted(), accepted_before) << text_of(slog);
    EXPECT_EQ(count_of(slog, "primary_connected"), connected_before) << text_of(slog);
    EXPECT_EQ(count_of(slog, "primary_lost"), 0U) << text_of(slog);
    EXPECT_EQ(count_of(plog, "answering_alone"), alone_before) << text_of(plog);
    EXPECT_EQ(count_of(plog, "standby_lost"), lost_before) << text_of(plog);

    EXPECT_EQ(primary.stop(), kExitStopped);
    ASSERT_TRUE(standby.logged("primary_lost"));
    EXPECT_EQ(standby.stop(), kExitStopped);
    expect_same_state(p, s);
}

TEST(ReplicationLinkFault,
     AStallPastTheSilenceLosesThePrimaryTheWitnessPromotesTheStandbyAndFencesIt) {
    oeme::test::TempFolder folder{"fault_long_stall"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);

    config::NodeConfig p = primary_config(folder.path());
    FaultProxy to_witness{"127.0.0.1", static_cast<std::uint16_t>(w.witness_port)};
    auto relay = std::make_unique<FaultProxy>("127.0.0.1", p.replication_port);
    p.witness_address = "127.0.0.1:" + std::to_string(to_witness.port());
    config::NodeConfig s = standby_config(p, folder.path(), relay->port());
    s.witness_address = witness_at;
    s.standby_silence_ms = 300;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    auto primary = std::make_unique<Running>(p, reference(), plog, hooks);
    const ResumeAtExit reconnect{to_witness};
    ASSERT_TRUE(primary->logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);

    relay->stall();
    to_witness.stall();
    const std::int64_t taken = served->submit_client(bid(101, 1, 10));
    ASSERT_GE(taken, 0);
    ASSERT_TRUE(eventually([&] {
        return count_of(slog, "primary_lost") > 0 || count_of(slog, "granted") > 0;
    })) << text_of(slog);
    EXPECT_FALSE(served->await_for(taken, 1s)) << "an isolated primary answered alone";

    relay.reset();
    ASSERT_TRUE(standby.logged("granted")) << text_of(slog) << "\n" << text_of(wlog);
    ASSERT_TRUE(standby.logged("serving")) << text_of(slog);
    EXPECT_EQ(standby.node().epoch(), 2U);
    EXPECT_EQ(standby.node().role(), "PRIMARY");
    EXPECT_TRUE(logged_with(slog, "old_primary_told", {"\"epoch\":2", "\"reached\":0"}, 0ms))
        << text_of(slog);
    EXPECT_FALSE(served->await_for(taken, 100ms)) << "the old primary answered after the grant";
    EXPECT_FALSE(primary->exit(0ms).has_value()) << "fenced before it could hear of the epoch";

    to_witness.resume();
    EXPECT_EQ(primary->exit(), kExitHalted) << text_of(plog);
    EXPECT_TRUE(logged_with(plog, "fenced", {"\"by\":\"witness\"", "\"witness_epoch\":2"}, 0ms))
        << text_of(plog);
    primary.reset();
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(ReplicationLinkFault, AnIsolatedPrimaryWhosePortStillTakesConnectionsIsReplacedAllTheSame) {
    oeme::test::TempFolder folder{"fault_isolated_port_open"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);

    config::NodeConfig p = primary_config(folder.path());
    FaultProxy to_witness{"127.0.0.1", static_cast<std::uint16_t>(w.witness_port)};
    FaultProxy relay{"127.0.0.1", p.replication_port};
    p.witness_address = "127.0.0.1:" + std::to_string(to_witness.port());
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.witness_address = witness_at;
    s.standby_silence_ms = 300;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    auto primary = std::make_unique<Running>(p, reference(), plog, hooks);
    const ResumeAtExit reconnect{to_witness};
    ASSERT_TRUE(primary->logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    const std::size_t accepted_before = relay.accepted();

    relay.stall();
    to_witness.stall();
    const std::int64_t taken = served->submit_client(bid(101, 1, 10));
    ASSERT_GE(taken, 0);
    ASSERT_TRUE(standby.logged("granted")) << text_of(slog) << "\n" << text_of(wlog);
    EXPECT_TRUE(logged_with(slog, "granted", {"\"silent_ms\"", "\"epoch\":2"}, 0ms))
        << "granted by a path other than the silence: " << text_of(slog);
    EXPECT_TRUE(relay.await_accepted(accepted_before + 1, kWait))
        << "the standby's connections were not taken, so this was not the case under test";
    ASSERT_TRUE(standby.logged("serving")) << text_of(slog);
    EXPECT_EQ(standby.node().epoch(), 2U);
    EXPECT_EQ(standby.node().role(), "PRIMARY");
    EXPECT_TRUE(witness.logged("granted", 0ms)) << text_of(wlog);
    EXPECT_FALSE(served->await_for(taken, 100ms)) << "the old primary answered after the grant";

    to_witness.resume();
    EXPECT_EQ(primary->exit(), kExitHalted) << text_of(plog);
    EXPECT_TRUE(logged_with(plog, "fenced", {"\"by\":\"witness\"", "\"witness_epoch\":2"}, 0ms))
        << text_of(plog);
    primary.reset();
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(ReplicationLinkFault, AStandbyThatHasNotHeardItsPrimarySinceItStartedClaimsNothingOnSilence) {
    oeme::test::TempFolder folder{"fault_never_heard"};
    const auto plog = folder.path() / "plog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    FaultProxy to_witness{"127.0.0.1", static_cast<std::uint16_t>(w.witness_port)};
    FaultProxy relay{"127.0.0.1", p.replication_port};
    p.witness_address = "127.0.0.1:" + std::to_string(to_witness.port());
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.witness_address = witness_at;
    s.standby_silence_ms = 300;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    auto primary = std::make_unique<Running>(p, reference(), plog, hooks);
    const ResumeAtExit reconnect{to_witness};
    ASSERT_TRUE(primary->logged("serving")) << text_of(plog);
    {
        Running first{s, {}, folder.path() / "slog1"};
        ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog);
        ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
        core::PipelinedExchangeCore* const served = serving.load();
        ASSERT_NE(served, nullptr);
        place_and_cancel(*served, 1, 10);
        to_witness.stall();
        EXPECT_EQ(first.stop(), kExitStopped);
    }
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);

    relay.stall();
    const std::size_t accepted = relay.accepted();
    const auto slog = folder.path() / "slog2";
    Running standby{s, {}, slog};
    ASSERT_TRUE(standby.logged("following")) << text_of(slog);
    ASSERT_TRUE(relay.await_accepted(accepted + 1, kWait))
        << "the standby did not connect, so this is not the case under test: " << text_of(slog);
    std::this_thread::sleep_for(1'500ms);
    EXPECT_FALSE(standby.logged("granted", 0ms))
        << "a standby that never heard its primary claimed the line: " << text_of(slog);
    EXPECT_FALSE(witness.logged("granted", 0ms)) << text_of(wlog);
    EXPECT_EQ(witness_holds(witness_at), (std::optional<std::pair<std::uint64_t, std::uint32_t>>{
                                             std::pair<std::uint64_t, std::uint32_t>{1, 1}}));

    relay.resume();
    ASSERT_TRUE(eventually([&] {
        const core::PipelinedExchangeCore* served = serving.load();
        return served->replicator()->connected() && !served->replicator()->degraded();
    })) << text_of(plog)
        << "\n"
        << text_of(slog);
    place_and_cancel(*serving.load(), 200, 1);
    relay.stall();
    ASSERT_TRUE(standby.logged("granted")) << text_of(slog) << "\n" << text_of(wlog);
    EXPECT_TRUE(logged_with(slog, "granted", {"\"silent_ms\"", "\"epoch\":2"}, 0ms))
        << text_of(slog);
    ASSERT_TRUE(standby.logged("serving")) << text_of(slog);

    to_witness.resume();
    EXPECT_EQ(primary->exit(), kExitHalted) << text_of(plog);
    primary.reset();
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(ReplicationLinkFault, ALinkCutInTheMiddleOfAFrameIsFollowedAgainAndNoTornFrameIsApplied) {
    oeme::test::TempFolder folder{"fault_cut_frame"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const config::NodeConfig p = primary_config(folder.path());
    FaultProxy relay{"127.0.0.1", p.replication_port};
    const config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);

    // The counts are odd and the frames a few hundred bytes: the cut falls inside one.
    const std::size_t seeded = count_of(slog, "seeding");
    const std::size_t connected = count_of(slog, "primary_connected");
    std::int64_t first = 1;
    std::size_t lost = 0;
    for (const auto& [how, bytes] : {std::pair{Cut::CLOSE, std::uint64_t{3'001}},
                                     std::pair{Cut::RESET, std::uint64_t{7'919}}}) {
        relay.cut_after(bytes, Way::TO_CLIENT, how);
        place_and_cancel(*served, first, 2'000);
        first += 2'000;
        ++lost;
        ASSERT_TRUE(counts(slog, "primary_lost", lost)) << text_of(slog);
        ASSERT_TRUE(counts(slog, "primary_connected", connected + lost)) << text_of(slog);
        ASSERT_TRUE(standby_whole(*served)) << text_of(slog) << "\n" << text_of(plog);
        place_and_cancel(*served, first, 10);
        first += 10;
    }
    EXPECT_EQ(count_of(slog, "halted"), 0U) << text_of(slog);
    EXPECT_EQ(count_of(slog, "state_differs"), 0U) << text_of(slog);
    EXPECT_EQ(count_of(slog, "seeding"), seeded) << "seeded again after a cut: " << text_of(slog);

    EXPECT_EQ(primary.stop(), kExitStopped);
    ASSERT_TRUE(counts(slog, "primary_lost", lost + 1));
    EXPECT_EQ(standby.stop(), kExitStopped);
    expect_same_state(p, s);
}

TEST(ReplicationLinkFault, AStandbyCatchingUpOverALinkThatDripsEndsWithThePrimarysState) {
    oeme::test::TempFolder folder{"fault_drip"};
    const auto plog = folder.path() / "plog";
    const config::NodeConfig p = primary_config(folder.path());
    FaultProxy relay{"127.0.0.1", p.replication_port};
    const config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, folder.path() / "slog1");
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);

    EXPECT_EQ(standby->stop(), kExitStopped);
    standby.reset();
    place_and_cancel(*served, 1, 3'000);
    const std::size_t whole_before = count_of(plog, "standby_whole");

    relay.drip(512, 1ms, Way::TO_CLIENT);
    const auto slog = folder.path() / "slog2";
    standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(standby->logged("primary_connected")) << text_of(slog);
    ASSERT_TRUE(counts(plog, "standby_whole", whole_before + 1)) << text_of(slog) << "\n"
                                                                 << text_of(plog);
    ASSERT_TRUE(standby_whole(*served));
    EXPECT_EQ(count_of(slog, "seeding"), 0U) << "caught up from its own folder: " << text_of(slog);
    EXPECT_EQ(count_of(slog, "halted"), 0U) << text_of(slog);
    EXPECT_EQ(count_of(slog, "primary_lost"), 0U) << text_of(slog);

    relay.resume();
    place_and_cancel(*served, 10'000, 10);
    ASSERT_TRUE(standby_whole(*served));
    EXPECT_EQ(primary.stop(), kExitStopped);
    ASSERT_TRUE(standby->logged("primary_lost"));
    EXPECT_EQ(standby->stop(), kExitStopped);
    expect_same_state(p, s);
}

TEST(WitnessLinkFault, WithItsStandbyThePrimaryAnswersPastAStalledWitnessAndAloneItWaitsForALease) {
    oeme::test::TempFolder folder{"fault_witness_stall"};
    const auto plog = folder.path() / "plog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    FaultProxy to_witness{"127.0.0.1", static_cast<std::uint16_t>(w.witness_port)};
    p.witness_address = "127.0.0.1:" + std::to_string(to_witness.port());
    config::NodeConfig s = standby_config(p, folder.path(), p.replication_port);
    s.witness_address = witness_at;
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, folder.path() / "slog");
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);

    to_witness.stall();
    const std::int64_t with_standby = served->submit_client(bid(100, 1, 10));
    ASSERT_GE(with_standby, 0);
    EXPECT_TRUE(served->await_for(with_standby, kWait)) << text_of(plog);

    const std::size_t alone_before = count_of(plog, "answering_alone");
    EXPECT_EQ(standby->stop(), kExitStopped);
    standby.reset();
    const std::int64_t alone = served->submit_client(bid(101, 2, 10));
    ASSERT_GE(alone, 0);
    ASSERT_TRUE(counts(plog, "answering_alone", alone_before + 1)) << text_of(plog);
    EXPECT_FALSE(served->await_for(alone, 1s)) << "answered alone without the witness's lease";

    to_witness.resume();
    EXPECT_TRUE(served->await_for(alone, kWait)) << text_of(plog);
    EXPECT_TRUE(witness.logged("holder_alone")) << text_of(wlog);
    EXPECT_FALSE(primary.logged("fenced", 0ms)) << text_of(plog);
    EXPECT_EQ(primary.stop(), kExitStopped);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(WitnessLinkFault,
     AloneThePrimaryAnswersAcrossACutAndStopsOnceTheWitnessIsUnreachablePastTheLease) {
    oeme::test::TempFolder folder{"fault_witness_cut"};
    const auto plog = folder.path() / "plog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    config::NodeConfig p = primary_config(folder.path());
    FaultProxy to_witness{"127.0.0.1", static_cast<std::uint16_t>(w.witness_port)};
    p.witness_address = "127.0.0.1:" + std::to_string(to_witness.port());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    ASSERT_TRUE(witness.logged("holder_alone")) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    const std::int64_t leased = served->submit_client(bid(100, 1, 10));
    ASSERT_GE(leased, 0);
    EXPECT_TRUE(served->await_for(leased, kWait));

    to_witness.cut(Cut::RESET);
    ASSERT_TRUE(to_witness.await_accepted(2, kWait));
    const std::int64_t after_cut = served->submit_client(bid(101, 2, 10));
    ASSERT_GE(after_cut, 0);
    EXPECT_TRUE(served->await_for(after_cut, kWait)) << text_of(plog);

    to_witness.refuse(true);
    to_witness.cut(Cut::RESET);
    std::this_thread::sleep_for(600ms);
    const std::int64_t unleased = served->submit_client(bid(102, 3, 10));
    ASSERT_GE(unleased, 0);
    EXPECT_FALSE(served->await_for(unleased, 1s)) << "answered alone after the lease ran out";

    to_witness.refuse(false);
    EXPECT_TRUE(served->await_for(unleased, kWait)) << text_of(plog);
    EXPECT_FALSE(primary.logged("fenced", 0ms)) << text_of(plog);
    EXPECT_EQ(primary.stop(), kExitStopped);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

class KeptCore {
public:
    explicit KeptCore(core::Replicator::Config::OnLoss on_loss)
        : core_{core::ExchangeCoreConfig{}, core::PipelineConfig{.ring_buffer_size = 1'024,
                                                                 .journaling_enabled = true,
                                                                 .replication = true,
                                                                 .replica_on_loss = on_loss,
                                                                 .replica_loss_timeout = 50ms}} {
        EXPECT_TRUE(journal_.start_journal(0));
        core_.set_storage(journal_);
        core_.set_replication(endpoint_);
        core_.start();
    }
    ~KeptCore() {
        core_.stop();
        unfollow();
    }
    KeptCore(const KeptCore&) = delete;
    KeptCore& operator=(const KeptCore&) = delete;

    core::PipelinedExchangeCore& core() { return core_; }
    [[nodiscard]] const core::Replicator& replicator() const { return *core_.replicator(); }
    core::MemoryEndpoint& endpoint() { return endpoint_; }

    void follow() {
        standby_core_ = std::make_unique<core::PipelinedExchangeCore>(
            core::ExchangeCoreConfig{}, core::PipelineConfig{.ring_buffer_size = 1'024});
        standby_ = std::make_unique<core::StandbyReplica>(*standby_core_, nullptr,
                                                          core::StandbyReplica::Config{});
        standby_->start(endpoint_.connect());
    }
    void unfollow() {
        if (standby_ != nullptr) {
            standby_->stop();
            standby_.reset();
        }
    }

    std::int64_t answer(std::int64_t first, std::int64_t count) {
        std::int64_t last = -1;
        for (std::int64_t i = 0; i < count; ++i) {
            last = core_.submit_client(bid(100, first + i, 10));
        }
        EXPECT_GE(last, 0);
        EXPECT_TRUE(core_.await_for(last, kWait));
        return last;
    }

private:
    core::MemorySnapshotStorage journal_;
    core::MemoryEndpoint endpoint_;
    core::PipelinedExchangeCore core_;
    std::unique_ptr<core::PipelinedExchangeCore> standby_core_;
    std::unique_ptr<core::StandbyReplica> standby_;
};

class RawStandby {
public:
    RawStandby(core::MemoryEndpoint& endpoint, std::uint64_t fingerprint, std::int64_t held)
        : RawStandby{endpoint.connect(), fingerprint, held, 0} {}
    RawStandby(std::unique_ptr<core::ReplicationLink> link,
               std::uint64_t fingerprint,
               std::int64_t held,
               std::uint64_t epoch)
        : link_{std::move(link)} {
        if (link_ == nullptr) {
            ADD_FAILURE() << "no link to greet on";
            return;
        }
        constexpr auto kPayload = static_cast<std::uint32_t>(core::kHelloPayloadBytes);
        std::array<std::byte, core::kReplicationHeaderBytes + core::kHelloPayloadBytes> hello{};
        const core::ReplicationHeader header{.type = core::ReplicationMessage::HELLO,
                                             .sequence = held,
                                             .epoch = epoch,
                                             .payload = kPayload};
        core::encode_replication_header(header, hello.data());
        const std::array<std::byte, core::kHelloPayloadBytes> payload =
            core::hello_payload(fingerprint);
        std::ranges::copy(payload, hello.begin() + core::kReplicationHeaderBytes);
        EXPECT_TRUE(link_->send(hello));
    }
    ~RawStandby() { close(); }
    RawStandby(const RawStandby&) = delete;
    RawStandby& operator=(const RawStandby&) = delete;

    void close() noexcept {
        if (link_ != nullptr) {
            link_->close();
        }
    }

    bool acknowledge_through(std::int64_t sequence) {
        if (link_ == nullptr) {
            return false;
        }
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        std::array<std::byte, 4'096> buffer{};
        while (std::chrono::steady_clock::now() < deadline) {
            core::ReplicationHeader header;
            std::span<const std::byte> payload;
            const core::MessageAssembler::Next next = incoming_.next(header, payload);
            if (next == core::MessageAssembler::Next::DAMAGED) {
                return false;
            }
            if (next == core::MessageAssembler::Next::MESSAGE) {
                if (header.type == core::ReplicationMessage::FRAME && header.sequence >= sequence) {
                    std::array<std::byte, core::kReplicationHeaderBytes> ack{};
                    core::encode_replication_header(
                        core::ReplicationHeader{.type = core::ReplicationMessage::ACK,
                                                .sequence = header.sequence,
                                                .epoch = 0,
                                                .payload = 0},
                        ack.data());
                    return link_->send(ack);
                }
                continue;
            }
            const std::ptrdiff_t got = link_->receive(buffer);
            if (got < 0) {
                return false;
            }
            if (got == 0) {
                std::this_thread::sleep_for(100us);
                continue;
            }
            incoming_.feed({buffer.data(), static_cast<std::size_t>(got)});
        }
        return false;
    }

private:
    std::unique_ptr<core::ReplicationLink> link_;
    core::MessageAssembler incoming_;
};

class LogFile {
public:
    explicit LogFile(std::filesystem::path path)
        : path_{std::move(path)}, file_{std::fopen(path_.c_str(), "a")}, log_{"keeper", file_} {}
    ~LogFile() { std::fclose(file_); }
    LogFile(const LogFile&) = delete;
    LogFile& operator=(const LogFile&) = delete;

    LifecycleLog& log() { return log_; }
    [[nodiscard]] const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
    std::FILE* file_;
    LifecycleLog log_;
};

std::int64_t steady_now() {
    return std::chrono::steady_clock::now().time_since_epoch().count();
}

TEST(LeaseKeeper, AReleaseOfAPrimaryAnsweringAloneTellsTheWitnessItsStandbyIsNotWhole) {
    oeme::test::TempFolder folder{"keeper_release"};
    const auto wlog = folder.path() / "wlog";
    config::NodeConfig w = witness_config(folder.path());
    w.witness_lease_ms = 60'000;
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    LogFile said{folder.path() / "klog"};
    WitnessClient claimant{witness_at};
    {
        KeptCore alone{core::Replicator::Config::OnLoss::DEGRADE};
        ASSERT_TRUE(eventually([&alone] { return alone.replicator().degraded(); }));
        alone.answer(1, 10);
        LeaseKeeper keeper{alone.core(), witness_at, 1, 1, said.log()};
        ASSERT_TRUE(keeper.start(5s));
        ASSERT_TRUE(witness.logged("holder_alone")) << text_of(wlog);
        EXPECT_FALSE(keeper.release(2s)) << "the release of a standby that is not whole succeeded";
        ASSERT_TRUE(logged_with(wlog, "released", {"\"standby_whole\":0"})) << text_of(wlog);
        EXPECT_TRUE(logged_with(said.path(), "lease_released", {"\"standby_whole\":0"}, 0ms))
            << text_of(said.path());
        const auto query = claimant.ask(Ask::QUERY, 2, 0, 0, 1s);
        ASSERT_TRUE(query.has_value());
        EXPECT_EQ(query->applied, 0) << "released not whole, the witness says whole";
        const auto refused = claimant.ask(Ask::CLAIM, 2, 1, 10, 1s);
        ASSERT_TRUE(refused.has_value());
        EXPECT_EQ(refused->kind, 0U) << "the standby was granted what was answered without it";
        EXPECT_EQ(refused->epoch, 1U);
    }

    WitnessClient holder{witness_at};
    const auto back = holder.ask(Ask::ADVANCE, 1, 1, 0, 1s);
    ASSERT_TRUE(back.has_value());
    ASSERT_EQ(back->kind, 1U);
    ASSERT_EQ(back->epoch, 2U);
    {
        KeptCore whole{core::Replicator::Config::OnLoss::WAIT};
        whole.follow();
        ASSERT_TRUE(eventually([&whole] { return whole.replicator().connected(); }));
        whole.answer(1, 10);
        ASSERT_TRUE(eventually([&whole] { return whole.replicator().standby_whole(); }));
        LeaseKeeper keeper{whole.core(), witness_at, 1, 2, said.log()};
        ASSERT_TRUE(keeper.start(5s));
        EXPECT_TRUE(keeper.release(2s)) << text_of(said.path());
        EXPECT_TRUE(logged_with(wlog, "released", {"\"epoch\":2", "\"standby_whole\":1"}))
            << text_of(wlog);
        const auto granted = claimant.ask(Ask::CLAIM, 2, 2, 10, 1s);
        ASSERT_TRUE(granted.has_value());
        EXPECT_EQ(granted->kind, 1U) << "released whole, the claim waited";
        EXPECT_EQ(granted->epoch, 3U);
    }
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(WitnessLinkFault, ARenewalThatSaysWholeEndsTheAloneLeaseEvenIfItsAnswerIsLost) {
    oeme::test::TempFolder folder{"fault_witness_whole_lost"};
    const auto wlog = folder.path() / "wlog";
    config::NodeConfig w = witness_config(folder.path());
    w.witness_lease_ms = 60'000;
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    FaultProxy to_witness{"127.0.0.1", static_cast<std::uint16_t>(w.witness_port)};
    LogFile said{folder.path() / "klog"};
    KeptCore kept{core::Replicator::Config::OnLoss::DEGRADE};
    ASSERT_TRUE(eventually([&kept] { return kept.replicator().degraded(); }));
    LeaseKeeper keeper{kept.core(), "127.0.0.1:" + std::to_string(to_witness.port()), 1, 1,
                       said.log()};
    const ResumeAtExit resume{to_witness};
    ASSERT_TRUE(keeper.start(5s));
    ASSERT_TRUE(witness.logged("holder_alone")) << text_of(wlog);
    EXPECT_GT(keeper.until().load(), steady_now() + std::chrono::nanoseconds{30s}.count())
        << "alone, the keeper holds no lease to answer alone";

    to_witness.stall(Way::TO_CLIENT);
    kept.follow();
    ASSERT_TRUE(eventually([&kept] { return kept.replicator().standby_whole(); }));
    ASSERT_TRUE(witness.logged("holder_whole_again")) << "the renewal never reached the witness";
    EXPECT_TRUE(eventually([&keeper] { return keeper.until().load() <= steady_now(); }, 2s))
        << "the lease to answer alone outlived a renewal that said the standby is whole";
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(WitnessNode, AStandbyCatchingUpWithLessThanWasAnsweredLetsNoClaimIn) {
    oeme::test::TempFolder folder{"witness_catching_up"};
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    LogFile said{folder.path() / "klog"};
    KeptCore kept{core::Replicator::Config::OnLoss::WAIT};
    kept.follow();
    ASSERT_TRUE(eventually([&kept] { return kept.replicator().connected(); }));
    const std::int64_t answered = kept.answer(1, 20);
    auto keeper = std::make_unique<LeaseKeeper>(kept.core(), witness_at, 1, 1, said.log());
    ASSERT_TRUE(keeper->start(5s));
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);

    kept.unfollow();
    ASSERT_TRUE(eventually([&kept] { return !kept.replicator().connected(); }));
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(count_of(wlog, "holder_alone"), 0U)
        << "a standby gone with everything answered was reported not whole: " << text_of(wlog);

    RawStandby back{kept.endpoint(), kept.core().fingerprint(), -1};
    ASSERT_TRUE(eventually([&kept] { return kept.replicator().acknowledged() == -1; }))
        << "the standby was not taken";
    EXPECT_FALSE(kept.replicator().degraded());
    EXPECT_FALSE(kept.replicator().standby_whole());
    ASSERT_TRUE(counts(wlog, "holder_alone", 1)) << text_of(wlog);
    WitnessClient asker{witness_at};
    const auto query = asker.ask(Ask::QUERY, 9, 0, 0, 1s);
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->applied, 0) << "the witness holds a standby that lacks answers whole";

    keeper->stop();
    std::this_thread::sleep_for(500ms);
    const auto refused = asker.ask(Ask::CLAIM, 2, 1, 10, 1s);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->kind, 0U) << "granted to a standby that lacks what was answered";
    EXPECT_EQ(refused->epoch, 1U);

    ASSERT_TRUE(back.acknowledge_through(answered));
    ASSERT_TRUE(eventually([&kept] { return kept.replicator().standby_whole(); }));
    keeper = std::make_unique<LeaseKeeper>(kept.core(), witness_at, 1, 1, said.log());
    ASSERT_TRUE(keeper->start(5s));
    EXPECT_TRUE(counts(wlog, "holder_whole_again", 1)) << text_of(wlog);
    EXPECT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    keeper.reset();
    back.close();
    EXPECT_EQ(witness.stop(), kExitStopped);
}

constexpr std::int64_t kStalledOrder = 7'001;
constexpr std::int64_t kAfterOrder = 7'002;

TEST(StalledPrimary, ACoreThatStallsRenewsNoLeaseGoesQuietAndIsReplacedThenFenced) {
    oeme::test::TempFolder folder{"stalled_core"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    p.witness_address = witness_at;
    p.witness_progress_ms = 1'000;
    config::NodeConfig s = standby_config(p, folder.path(), p.replication_port);
    s.standby_silence_ms = 300;
    StallAt stall{kStalledOrder};
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    stall.hook(hooks);
    auto primary = std::make_unique<Running>(p, reference(), plog, hooks);
    const StallAt::Release unstall{stall};
    ASSERT_TRUE(primary->logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    const std::uint64_t refused_before = served->replicator()->counters().refused;
    EXPECT_EQ(served->replicator()->counters().quiets, 0U);

    const auto submitted = std::chrono::steady_clock::now();
    const std::int64_t stalled = served->submit_client(bid(101, kStalledOrder, 10));
    ASSERT_GE(stalled, 0);
    ASSERT_TRUE(stall.await_held()) << text_of(plog);
    const auto quiet_until = submitted + 500ms;
    const auto now = std::chrono::steady_clock::now();
    EXPECT_FALSE(primary->logged(
        "progress_lost",
        now < quiet_until ? std::chrono::duration_cast<std::chrono::milliseconds>(quiet_until - now)
                          : std::chrono::milliseconds{0}))
        << "judged stalled before the bound: " << text_of(plog);
    EXPECT_FALSE(standby.logged("granted", 0ms)) << text_of(slog);

    ASSERT_TRUE(logged_with(plog, "progress_lost", {"\"stage\":\"results\""})) << text_of(plog);
    EXPECT_TRUE(eventually([served] { return served->replicator()->quiet(); }))
        << "the replication port stayed heard";
    EXPECT_GE(served->replicator()->counters().quiets, 1U);
    stall.watch(kAfterOrder);
    EXPECT_GE(served->submit_client(bid(102, kAfterOrder, 10)), 0);

    ASSERT_TRUE(standby.logged("granted")) << text_of(slog) << "\n" << text_of(wlog);
    EXPECT_TRUE(logged_with(slog, "granted", {"\"silent_ms\"", "\"epoch\":2"}, 0ms))
        << text_of(slog);
    ASSERT_TRUE(standby.logged("serving")) << text_of(slog);
    EXPECT_EQ(standby.node().epoch(), 2U);
    EXPECT_EQ(standby.node().role(), "PRIMARY");
    EXPECT_TRUE(witness.logged("granted", 0ms)) << text_of(wlog);
    EXPECT_EQ(served->replicator()->counters().refused, refused_before)
        << "a standby turned away for want of progress was counted as refused";
    EXPECT_FALSE(primary->logged("progress_back", 0ms)) << text_of(plog);

    stall.release();
    EXPECT_EQ(primary->exit(), kExitHalted) << text_of(plog);
    EXPECT_TRUE(logged_with(plog, "halted", {"fenced"}, 0ms)) << text_of(plog);
    EXPECT_FALSE(stall.watched_answered()) << "the old primary answered after the grant";
    primary.reset();
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(StalledPrimary, AStalledPrimaryThatNoStandbyCanReachHearsOfTheNewEpochFromTheWitness) {
    oeme::test::TempFolder folder{"stalled_unreached"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    p.witness_address = witness_at;
    p.witness_progress_ms = 1'000;
    FaultProxy relay{"127.0.0.1", p.replication_port};
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.witness_address = witness_at;
    s.standby_silence_ms = 300;
    StallAt stall{kStalledOrder};
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    stall.hook(hooks);
    auto primary = std::make_unique<Running>(p, reference(), plog, hooks);
    const StallAt::Release unstall{stall};
    ASSERT_TRUE(primary->logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);

    relay.refuse(true);
    const std::int64_t stalled = served->submit_client(bid(101, kStalledOrder, 10));
    ASSERT_GE(stalled, 0);
    ASSERT_TRUE(stall.await_held()) << text_of(plog);
    ASSERT_TRUE(logged_with(plog, "progress_lost", {"\"stage\":\"results\""})) << text_of(plog);
    ASSERT_TRUE(standby.logged("granted")) << text_of(slog) << "\n" << text_of(wlog);
    ASSERT_TRUE(standby.logged("serving")) << text_of(slog);
    EXPECT_EQ(standby.node().epoch(), 2U);

    EXPECT_TRUE(logged_with(plog, "fenced", {"\"by\":\"witness\"", "\"witness_epoch\":2"}, 5s))
        << text_of(plog);
    EXPECT_FALSE(primary->logged("progress_back", 0ms)) << "it moved again: " << text_of(plog);
    stall.release();
    EXPECT_EQ(primary->exit(), kExitHalted) << text_of(plog);
    primary.reset();
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(StalledPrimary, AnIdlePrimaryKeepsItsLeaseAndItsStandbyPastTheProgressBound) {
    oeme::test::TempFolder folder{"stalled_idle"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    p.witness_address = witness_at;
    p.witness_progress_ms = 1'000;
    config::NodeConfig s = standby_config(p, folder.path(), p.replication_port);
    s.standby_silence_ms = 300;
    StallAt stall{kStalledOrder};
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    stall.hook(hooks);
    Running primary{p, reference(), plog, hooks};
    const StallAt::Release unstall{stall};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    const std::uint64_t connections = served->replicator()->counters().connections;

    std::this_thread::sleep_for(2'500ms);
    EXPECT_FALSE(primary.logged("progress_lost", 0ms)) << text_of(plog);
    EXPECT_FALSE(served->replicator()->quiet());
    EXPECT_EQ(served->replicator()->counters().quiets, 0U);
    EXPECT_EQ(served->replicator()->counters().connections, connections)
        << "the standby was let go by an idle primary";
    EXPECT_FALSE(standby->logged("primary_lost", 0ms)) << text_of(slog);
    EXPECT_FALSE(standby->logged("granted", 0ms)) << text_of(slog);
    EXPECT_EQ(witness_holds(witness_at), (std::optional<std::pair<std::uint64_t, std::uint32_t>>{
                                             std::pair<std::uint64_t, std::uint32_t>{1, 1}}));

    const std::int64_t stalled = served->submit_client(bid(101, kStalledOrder, 10));
    ASSERT_GE(stalled, 0);
    ASSERT_TRUE(stall.await_held()) << text_of(plog);
    std::this_thread::sleep_for(200ms);
    stall.release();
    EXPECT_TRUE(served->await_for(stalled, kWait)) << text_of(plog);
    place_and_cancel(*served, 100, 10);
    EXPECT_FALSE(primary.logged("progress_lost", 200ms)) << text_of(plog);
    EXPECT_EQ(served->replicator()->counters().quiets, 0U);
    EXPECT_FALSE(standby->logged("granted", 0ms)) << text_of(slog);

    // The standby first: stopped after the primary, it would claim the line the primary left.
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(StalledPrimary, AStallThatEndsBeforeItsStandbyClaimsKeepsTheLineAndTakesTheStandbyBack) {
    oeme::test::TempFolder folder{"stalled_back"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    p.witness_address = witness_at;
    p.witness_progress_ms = 1'000;
    p.metrics_port = free_port();
    config::NodeConfig s = standby_config(p, folder.path(), p.replication_port);
    s.metrics_port = 0;
    s.standby_silence_ms = 20'000;
    StallAt stall{kStalledOrder};
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    stall.hook(hooks);
    Running primary{p, reference(), plog, hooks};
    const StallAt::Release unstall{stall};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    const std::size_t lost_before = count_of(slog, "primary_lost");

    const std::int64_t stalled = served->submit_client(bid(101, kStalledOrder, 10));
    ASSERT_GE(stalled, 0);
    ASSERT_TRUE(stall.await_held()) << text_of(plog);
    ASSERT_TRUE(logged_with(plog, "progress_lost", {"\"stage\":\"results\""})) << text_of(plog);
    const std::string lost_metrics = scrape(p.metrics_port);
    EXPECT_NE(lost_metrics.find("\noeme_primary_progressing 0\n"), std::string::npos)
        << lost_metrics;
    EXPECT_NE(lost_metrics.find("\noeme_primary_progress_lost_total 1\n"), std::string::npos)
        << lost_metrics;
    EXPECT_TRUE(eventually([served] { return served->replicator()->quiet(); }));
    EXPECT_TRUE(counts(slog, "primary_lost", lost_before + 1)) << text_of(slog);

    stall.release();
    EXPECT_TRUE(served->await_for(stalled, kWait)) << text_of(plog);
    ASSERT_TRUE(primary.logged("progress_back")) << text_of(plog);
    const std::string back_metrics = scrape(p.metrics_port);
    EXPECT_NE(back_metrics.find("\noeme_primary_progressing 1\n"), std::string::npos)
        << back_metrics;
    EXPECT_NE(back_metrics.find("\noeme_primary_progress_lost_total 1\n"), std::string::npos)
        << "a counter: the stall stays counted once it ended: " << back_metrics;
    EXPECT_TRUE(eventually([served] { return !served->replicator()->quiet(); }));
    EXPECT_EQ(served->replicator()->counters().quiets, 1U);
    EXPECT_TRUE(standby_whole(*served)) << text_of(plog) << "\n" << text_of(slog);
    place_and_cancel(*served, 100, 10);
    EXPECT_FALSE(primary.logged("fenced", 0ms)) << text_of(plog);
    EXPECT_FALSE(primary.logged("halted", 0ms)) << text_of(plog);
    EXPECT_FALSE(standby->logged("granted", 0ms)) << text_of(slog);
    EXPECT_FALSE(witness.logged("granted", 0ms)) << text_of(wlog);
    EXPECT_EQ(witness_holds(witness_at), (std::optional<std::pair<std::uint64_t, std::uint32_t>>{
                                             std::pair<std::uint64_t, std::uint32_t>{1, 1}}));

    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(StalledPrimary, WithoutAProgressBoundAStageHeldForManyLeasesIsNotJudged) {
    oeme::test::TempFolder folder{"stalled_unbounded"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    const config::NodeConfig w = witness_config(folder.path());
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    p.witness_address = witness_at;
    p.witness_progress_ms = 0;
    p.metrics_port = free_port();
    config::NodeConfig s = standby_config(p, folder.path(), p.replication_port);
    s.metrics_port = 0;
    s.standby_silence_ms = 300;
    StallAt stall{kStalledOrder};
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    stall.hook(hooks);
    Running primary{p, reference(), plog, hooks};
    const StallAt::Release unstall{stall};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);

    const std::int64_t stalled = served->submit_client(bid(101, kStalledOrder, 10));
    ASSERT_GE(stalled, 0);
    ASSERT_TRUE(stall.await_held()) << text_of(plog);
    std::this_thread::sleep_for(1'500ms);
    EXPECT_FALSE(primary.logged("progress_lost", 0ms)) << text_of(plog);
    EXPECT_FALSE(served->replicator()->quiet());
    EXPECT_EQ(served->replicator()->counters().quiets, 0U);
    const std::string metrics = scrape(p.metrics_port);
    EXPECT_NE(metrics.find("\noeme_primary_progressing 1\n"), std::string::npos) << metrics;
    EXPECT_NE(metrics.find("\noeme_primary_progress_lost_total 0\n"), std::string::npos) << metrics;
    EXPECT_FALSE(standby->logged("granted", 0ms)) << text_of(slog);
    EXPECT_EQ(witness_holds(witness_at), (std::optional<std::pair<std::uint64_t, std::uint32_t>>{
                                             std::pair<std::uint64_t, std::uint32_t>{1, 1}}));

    stall.release();
    EXPECT_TRUE(served->await_for(stalled, kWait)) << text_of(plog);
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(SwitchoverFault, AStandbyLostDuringTheStopsDrainIsHandedNothingAndTheWitnessGrantsItNoClaim) {
    oeme::test::TempFolder folder{"switchover_lost"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto wlog = folder.path() / "wlog";
    config::NodeConfig w = witness_config(folder.path());
    w.witness_lease_ms = 60'000;
    Running witness{w, {}, wlog};
    ASSERT_TRUE(witness.logged("witness_ready")) << text_of(wlog);
    const std::string witness_at = "127.0.0.1:" + std::to_string(w.witness_port);
    config::NodeConfig p = primary_config(folder.path());
    p.witness_address = witness_at;
    FaultProxy relay{"127.0.0.1", p.replication_port};
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.standby_silence_ms = 60'000;
    p.standby_of = "127.0.0.1:" + std::to_string(s.replication_port);
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<bool> cut_at_stop{false};
    std::atomic<bool> alone_at_stop{false};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    hooks.stopping = [&] {
        if (!cut_at_stop.exchange(false)) {
            return;
        }
        relay.refuse(true);
        relay.cut(Cut::RESET);
        core::PipelinedExchangeCore* const served = serving.load();
        alone_at_stop.store(eventually([served] { return served->replicator()->degraded(); }, 10s));
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_TRUE(witness_says_whole(witness_at)) << text_of(wlog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    ASSERT_TRUE(eventually([served] { return served->replicator()->standby_whole(); }));

    cut_at_stop.store(true);
    std::string error;
    const std::optional<client::AdminAnswer> asked = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SWITCHOVER},
        {}, 10s, error);
    ASSERT_TRUE(asked.has_value()) << error;
    ASSERT_EQ(asked->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
        << asked->text;
    EXPECT_EQ(primary.exit(), kExitStopped) << text_of(plog);
    EXPECT_TRUE(alone_at_stop.load()) << "the primary never went on alone: " << text_of(plog);
    EXPECT_TRUE(logged_with(plog, "switchover_failed", {"\"acknowledged\""}, 0ms)) << text_of(plog);
    EXPECT_FALSE(primary.logged("handed_over", 0ms)) << text_of(plog);
    EXPECT_TRUE(witness.logged("holder_alone", 0ms)) << text_of(wlog);
    EXPECT_FALSE(witness.logged("released", 0ms))
        << "the witness was given the role back with the standby lacking answers: "
        << text_of(wlog);
    WitnessClient asker{witness_at};
    const auto query = asker.ask(Ask::QUERY, 9, 0, 0, 1s);
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->applied, 0) << "the witness holds the standby whole";
    EXPECT_FALSE(standby.logged("promoted", 0ms)) << text_of(slog);
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
    EXPECT_EQ(witness.stop(), kExitStopped);
}

TEST(SwitchoverFault, AStandbyBackWithLessThanWasAnsweredIsNotOneToSwitchOverTo) {
    oeme::test::TempFolder folder{"switchover_less"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    config::NodeConfig p = primary_config(folder.path());
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::WAIT;
    config::NodeConfig s = standby_config(p, folder.path(), p.replication_port);
    s.standby_silence_ms = 60'000;
    p.standby_of = "127.0.0.1:" + std::to_string(s.replication_port);
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<std::uint64_t> serving_epoch{0};
    NodeHooks hooks;
    hooks.serving = [&serving, &serving_epoch](core::PipelinedExchangeCore& core,
                                               std::uint64_t epoch) {
        if (serving.load() == nullptr) {
            serving_epoch.store(epoch);
            serving.store(&core);
        }
    };
    Running primary{p, reference(), plog, hooks};
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    const core::Replicator& replicator = *served->replicator();
    ASSERT_TRUE(eventually([&replicator] { return replicator.standby_whole(); }));

    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    ASSERT_TRUE(eventually([&replicator] { return !replicator.connected(); }));
    EXPECT_TRUE(replicator.standby_whole());

    RawStandby back{
        core::tcp_connect("127.0.0.1", static_cast<std::uint16_t>(p.replication_port), 1s),
        served->fingerprint(), -1, serving_epoch.load()};
    bool ended = false;
    const AtExit end_with_standby{[&] {
        if (ended) {
            return;
        }
        back.close();
        if (standby == nullptr) {
            standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
        }
        static_cast<void>(primary.stop());
        static_cast<void>(standby->stop());
    }};
    ASSERT_TRUE(eventually([&replicator] {
        return replicator.connected() && replicator.acknowledged() == -1;
    })) << "the standby was not taken: "
        << text_of(plog);
    EXPECT_FALSE(replicator.degraded());
    EXPECT_FALSE(replicator.standby_whole());

    std::string error;
    const std::optional<client::AdminAnswer> asked = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SWITCHOVER},
        {}, 10s, error);
    ASSERT_TRUE(asked.has_value()) << error;
    const bool refused =
        asked->result != static_cast<std::int32_t>(core::CommandResultCode::SUCCESS);
    EXPECT_TRUE(refused) << "a switchover was taken with a standby that lacks what was answered";
    EXPECT_NE(asked->text.find("not whole"), std::string::npos) << asked->text;

    back.close();
    standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    if (!refused) {
        const bool promoted = standby->logged("promoted");
        EXPECT_TRUE(promoted) << text_of(slog) << "\n" << text_of(plog);
        if (promoted) {
            ended = true;
            static_cast<void>(standby->stop());
            static_cast<void>(primary.stop());
        }
        return;
    }
    ASSERT_TRUE(eventually([&replicator] {
        return replicator.connected() && replicator.standby_whole();
    })) << text_of(plog);
    EXPECT_FALSE(primary.logged("switching_over", 0ms)) << text_of(plog);
    ended = true;
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
}

TEST(SwitchoverFault, AStandbyBackDuringTheStopsWaitIsWaitedForUntilItAcknowledgesTheLast) {
    oeme::test::TempFolder folder{"switchover_back"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    config::NodeConfig p = primary_config(folder.path());
    FaultProxy relay{"127.0.0.1", p.replication_port};
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.standby_silence_ms = 60'000;
    p.standby_of = "127.0.0.1:" + std::to_string(s.replication_port);
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<bool> cut_at_stop{false};
    std::atomic<bool> alone_at_stop{false};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    hooks.stopping = [&] {
        if (!cut_at_stop.exchange(false)) {
            return;
        }
        relay.refuse(true);
        relay.cut(Cut::RESET);
        core::PipelinedExchangeCore* const served = serving.load();
        alone_at_stop.store(eventually([served] { return served->replicator()->degraded(); }, 10s));
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    ASSERT_TRUE(eventually([served] { return served->replicator()->standby_whole(); }));

    cut_at_stop.store(true);
    std::string error;
    const std::optional<client::AdminAnswer> asked = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SWITCHOVER},
        {}, 10s, error);
    ASSERT_TRUE(asked.has_value()) << error;
    ASSERT_EQ(asked->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
        << asked->text;
    ASSERT_TRUE(logged_with(plog, "snapshot", {"\"why\":\"at_stop\""})) << text_of(plog);
    std::this_thread::sleep_for(300ms);
    EXPECT_FALSE(primary.logged("switchover_failed", 0ms))
        << "the stop gave the standby up once answers given alone passed the last command: "
        << text_of(plog);
    EXPECT_FALSE(primary.logged("handed_over", 0ms)) << text_of(plog);

    relay.refuse(false);
    std::optional<std::string> ended;
    ASSERT_TRUE(eventually([&] {
        ended = line_of(plog, "handed_over", {"\"last\""});
        if (!ended.has_value()) {
            ended = line_of(plog, "switchover_failed", {"\"last\""});
        }
        return ended.has_value();
    })) << text_of(plog);
    EXPECT_TRUE(alone_at_stop.load()) << "the primary never went on alone: " << text_of(plog);
    EXPECT_GE(number_in(*ended, "acknowledged"), number_in(*ended, "last"))
        << "the stop's wait ended before the standby acknowledged the last command: " << *ended;
    EXPECT_NE(ended->find("\"event\":\"handed_over\""), std::string::npos) << text_of(plog);
    EXPECT_TRUE(standby.logged("promoted")) << text_of(slog);
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
}

TEST(SwitchoverFault, AStandbyCutOffRightAfterItAcknowledgedTheLastIsWaitedForAndHandedTheRole) {
    oeme::test::TempFolder folder{"switchover_cut_after"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    config::NodeConfig p = primary_config(folder.path());
    FaultProxy relay{"127.0.0.1", p.replication_port};
    config::NodeConfig s = standby_config(p, folder.path(), relay.port());
    s.standby_silence_ms = 60'000;
    p.standby_of = "127.0.0.1:" + std::to_string(s.replication_port);
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<bool> cut_armed{false};
    std::atomic<bool> cut{false};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t epoch) {
        if (epoch == 1) {
            serving.store(&core);
        }
    };
    hooks.stopping = [&cut_armed] { cut_armed.store(true); };
    hooks.results = [&](const core::OrderCommand& cmd, const core::EventPoolView&) {
        if (cmd.command == OrderCommandType::PERSIST_STATE_RISK && cut_armed.exchange(false)) {
            relay.refuse(true);
            relay.cut(Cut::RESET);
            cut.store(true);
        }
    };
    Running primary{p, reference(), plog, hooks};
    ASSERT_TRUE(primary.logged("serving")) << text_of(plog);
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    ASSERT_NE(served, nullptr);
    place_and_cancel(*served, 1, 10);
    ASSERT_TRUE(eventually([served] { return served->replicator()->standby_whole(); }));

    std::string error;
    const std::optional<client::AdminAnswer> asked = client::ask_admin(
        p.journal_dir + "/admin.sock", wire::AdminRequest{.action = wire::AdminAction::SWITCHOVER},
        {}, 10s, error);
    ASSERT_TRUE(asked.has_value()) << error;
    ASSERT_EQ(asked->result, static_cast<std::int32_t>(core::CommandResultCode::SUCCESS))
        << asked->text;
    ASSERT_TRUE(logged_with(plog, "snapshot", {"\"why\":\"at_stop\""})) << text_of(plog);
    EXPECT_TRUE(cut.load()) << "the link was not cut at the stop snapshot";
    std::this_thread::sleep_for(300ms);
    EXPECT_FALSE(primary.logged("switchover_failed", 0ms))
        << "the stop went on with the standby gone: " << text_of(plog);
    EXPECT_FALSE(primary.logged("handed_over", 0ms)) << text_of(plog);

    relay.refuse(false);
    EXPECT_TRUE(primary.logged("handed_over")) << text_of(plog) << "\n" << text_of(slog);
    EXPECT_FALSE(primary.logged("switchover_failed", 0ms)) << text_of(plog);
    EXPECT_TRUE(standby.logged("promoted")) << text_of(slog);
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
}

std::pair<config::NodeConfig, config::NodeConfig> waiting_pair(
    const std::filesystem::path& folder) {
    config::NodeConfig p = primary_config(folder);
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::WAIT;
    config::NodeConfig s = standby_config(p, folder, p.replication_port);
    s.standby_silence_ms = 60'000;
    return {p, s};
}

template <class Stop>
std::pair<std::chrono::milliseconds, int> timed(Stop stop) {
    const auto began = std::chrono::steady_clock::now();
    const int code = stop();
    return {std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()
                                                                  - began),
            code};
}

TEST(WaitingPrimary, StopsCleanlyWhileItsStandbyAcknowledges) {
    oeme::test::TempFolder folder{"waiting_clean"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto [p, s] = waiting_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    Running standby{s, {}, slog};
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    place_and_cancel(*serving.load(), 1, 10);
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_TRUE(logged_with(plog, "snapshot", {"\"why\":\"at_stop\""}, 0ms)) << text_of(plog);
    EXPECT_FALSE(primary.logged("failed", 0ms)) << text_of(plog);
    EXPECT_EQ(standby.stop(), kExitStopped) << text_of(slog);
}

TEST(WaitingPrimary, WithNoStandbyItsStopFailsAtOnceAndSaysWhy) {
    oeme::test::TempFolder folder{"waiting_none"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto [p, s] = waiting_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    NodeHooks hooks;
    hooks.serving = [&serving](core::PipelinedExchangeCore& core, std::uint64_t) {
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    place_and_cancel(*served, 1, 10);
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    ASSERT_TRUE(eventually([served] { return !served->replicator()->connected(); }));

    bool ended = false;
    const AtExit unhold{[&] {
        if (!ended) {
            standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
            static_cast<void>(primary.exit());
        }
    }};
    const auto [took, code] = timed([&primary] {
        primary.signals().stop.store(true);
        return primary.exit(10s).value_or(-2);
    });
    ended = code != -2;
    EXPECT_EQ(code, kExitFailed) << text_of(plog);
    EXPECT_LT(took, 5s) << "the stop waited for a standby that was not there";
    EXPECT_TRUE(logged_with(plog, "failed", {"no standby while stopping"}, 0ms)) << text_of(plog);
    EXPECT_FALSE(primary.logged("stopped", 0ms)) << text_of(plog);
}

TEST(WaitingPrimary, AStandbyThatAcknowledgesNothingFailsItsStopAfterTheLossTimeout) {
    oeme::test::TempFolder folder{"waiting_frozen"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto [p, s] = waiting_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<std::uint64_t> serving_epoch{0};
    NodeHooks hooks;
    hooks.serving = [&serving, &serving_epoch](core::PipelinedExchangeCore& core,
                                               std::uint64_t epoch) {
        serving_epoch.store(epoch);
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    place_and_cancel(*served, 1, 10);
    const core::Replicator& replicator = *served->replicator();
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    ASSERT_TRUE(eventually([&replicator] { return !replicator.connected(); }));

    const std::int64_t held = replicator.acknowledged();
    RawStandby frozen{
        core::tcp_connect("127.0.0.1", static_cast<std::uint16_t>(p.replication_port), 1s),
        served->fingerprint(), held, serving_epoch.load()};
    ASSERT_TRUE(eventually([&replicator] { return replicator.connected(); })) << text_of(plog);
    bool ended = false;
    const AtExit unhold{[&] {
        if (!ended) {
            frozen.close();
            standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
            static_cast<void>(primary.exit());
        }
    }};
    const auto [took, code] = timed([&primary] {
        primary.signals().stop.store(true);
        return primary.exit(10s).value_or(-2);
    });
    ended = code != -2;
    EXPECT_EQ(code, kExitFailed) << text_of(plog);
    EXPECT_GE(took, 200ms) << "the standby was not given the loss timeout";
    EXPECT_LT(took, 5s) << "the stop waited for a standby that acknowledged nothing";
    EXPECT_TRUE(logged_with(plog, "failed", {"acknowledged nothing"}, 0ms)) << text_of(plog);
}

TEST(WaitingPrimary, LogsAStandbyBackWithLessWholeOnlyOnceItHasCaughtUp) {
    oeme::test::TempFolder folder{"waiting_whole_log"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const auto [p, s] = waiting_pair(folder.path());
    std::atomic<core::PipelinedExchangeCore*> serving{nullptr};
    std::atomic<std::uint64_t> serving_epoch{0};
    NodeHooks hooks;
    hooks.serving = [&serving, &serving_epoch](core::PipelinedExchangeCore& core,
                                               std::uint64_t epoch) {
        serving_epoch.store(epoch);
        serving.store(&core);
    };
    Running primary{p, reference(), plog, hooks};
    auto standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(primary.logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    core::PipelinedExchangeCore* const served = serving.load();
    place_and_cancel(*served, 1, 10);
    const core::Replicator& replicator = *served->replicator();
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
    standby.reset();
    ASSERT_TRUE(counts(plog, "standby_lost", 1)) << text_of(plog);
    EXPECT_EQ(count_of(plog, "standby_whole"), 1U) << text_of(plog);

    const std::int64_t answered = served->stage_positions().replicated;
    RawStandby back{
        core::tcp_connect("127.0.0.1", static_cast<std::uint16_t>(p.replication_port), 1s),
        served->fingerprint(), -1, serving_epoch.load()};
    ASSERT_TRUE(counts(plog, "standby_connected", 2)) << text_of(plog);
    std::this_thread::sleep_for(200ms);
    EXPECT_FALSE(replicator.degraded());
    EXPECT_EQ(count_of(plog, "standby_whole"), 1U)
        << "a standby that lacks what was answered was logged whole: " << text_of(plog);

    ASSERT_TRUE(back.acknowledge_through(answered));
    EXPECT_TRUE(counts(plog, "standby_whole", 2)) << text_of(plog);

    back.close();
    ASSERT_TRUE(counts(plog, "standby_lost", 2)) << text_of(plog);
    standby = std::make_unique<Running>(s, config::ReferenceData{}, slog);
    ASSERT_TRUE(counts(plog, "standby_connected", 3)) << text_of(plog);
    ASSERT_TRUE(eventually([&replicator] {
        return replicator.connected() && replicator.standby_whole();
    })) << text_of(plog);
    EXPECT_EQ(primary.stop(), kExitStopped) << text_of(plog);
    EXPECT_EQ(standby->stop(), kExitStopped) << text_of(slog);
}

wire::Key key_of(std::uint8_t n) {
    wire::Key key{};
    key.fill(n);
    return key;
}

std::string hex(const wire::Key& key) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out;
    for (const std::uint8_t b : key) {
        out += kDigits[b >> 4];
        out += kDigits[b & 15];
    }
    return out;
}

class GatewayLinkFault : public ::testing::Test {
protected:
    oeme::test::TempFolder folder{"fault_gateway"};
    config::NodeConfig c;
    std::unique_ptr<Running> node;
    std::uint16_t gateway = 0;

    std::filesystem::path log_file() const { return folder.path() / "log"; }

    void start() {
        const auto sessions = folder.path() / "sessions";
        {
            std::ofstream out{sessions};
            out << "1 100 " << hex(key_of(1)) << " 0 0 yes\n"
                << "2 101 " << hex(key_of(2)) << " 0 0 no\n";
        }
        std::filesystem::permissions(sessions, std::filesystem::perms::owner_read
                                                   | std::filesystem::perms::owner_write);
        c = node_config(folder.path() / "journal");
        c.gateway_address = "127.0.0.1";
        c.gateway_port = free_port();
        c.gateway_sessions = sessions.string();
        c.gateway_heartbeat_ms = 200;
        c.metrics_port = free_port();
        configure(c);
        node = std::make_unique<Running>(c, reference(), log_file());
        ASSERT_TRUE(node->logged("gateway_listening")) << text_of(log_file());
        gateway = node->node().gateway_port();
        ASSERT_NE(gateway, 0);
    }

    virtual void configure(config::NodeConfig& /*config*/) {}

    static std::unique_ptr<client::Session> logged_in(std::uint16_t port, std::uint32_t id) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", port, error);
        EXPECT_NE(connection, nullptr) << error;
        if (connection == nullptr) {
            return nullptr;
        }
        auto session = std::make_unique<client::Session>(std::move(connection), id,
                                                         key_of(static_cast<std::uint8_t>(id)));
        const client::LoginOutcome outcome = session->login(kWait);
        EXPECT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
        if (!outcome.accepted) {
            return nullptr;
        }
        return session;
    }

    template <class M>
    static std::optional<M> next_of(client::Session& session) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (std::chrono::steady_clock::now() < deadline) {
            const auto frame = session.next(200ms);
            if (!frame) {
                if (session.connection().closed()) {
                    return std::nullopt;
                }
                continue;
            }
            if (const auto message = wire::as<M>(*frame)) {
                return message;
            }
        }
        return std::nullopt;
    }

    static wire::NewOrder order(std::int64_t cl_ord_id,
                                std::uint8_t side,
                                std::uint8_t type,
                                std::int64_t price,
                                std::int64_t size) {
        return wire::NewOrder{.cl_ord_id = cl_ord_id,
                              .symbol = kSpot,
                              .side = side,
                              .type = type,
                              .price = price,
                              .size = size};
    }

    static void rest_an_ask(client::Session& maker) {
        maker.place(order(1, wire::kAsk, wire::kGtc, 100, 5));
        const auto rested = next_of<wire::Ack>(maker);
        ASSERT_TRUE(rested.has_value());
        ASSERT_EQ(rested->result, 100) << wire::result_name(rested->result);
    }

    void expect_the_ask_cancelled() const {
        auto taker = logged_in(gateway, 2);
        ASSERT_NE(taker, nullptr);
        taker->place(order(1, wire::kBid, wire::kIoc, 100, 1));
        const auto ack = next_of<wire::Ack>(*taker);
        ASSERT_TRUE(ack.has_value());
        EXPECT_EQ(ack->result, 100) << wire::result_name(ack->result);
        const auto done = next_of<wire::OrderDone>(*taker);
        ASSERT_TRUE(done.has_value());
        EXPECT_EQ(done->why, wire::Why::NOT_PUT_IN) << "it traded with an ask that should be gone";
    }

    bool metrics_say(std::string_view line) const {
        return eventually([&] { return scrape(c.metrics_port).find(line) != std::string::npos; });
    }
};

class SlowLinkGateway : public GatewayLinkFault {
protected:
    void configure(config::NodeConfig& config) override {
        config.gateway_send_buffer_kb = 4;
        config.gateway_idle_timeout_ms = 60'000;
    }
};

TEST_F(SlowLinkGateway, AClientWhoseLinkStallsIsDroppedAsASlowClientAndItsOrdersCancelled) {
    ASSERT_NO_FATAL_FAILURE(start());
    FaultProxy relay{"127.0.0.1", gateway, FaultProxy::Options{.socket_buffer = 4'096}};
    auto maker = logged_in(relay.port(), 1);
    ASSERT_NE(maker, nullptr);
    ASSERT_NO_FATAL_FAILURE(rest_an_ask(*maker));

    relay.stall(Way::TO_CLIENT);
    for (std::int64_t id = 2; id <= 40'000; ++id) {
        if (maker->place(order(id, wire::kAsk, wire::kIoc, 200, 1)) == 0) {
            break;
        }
        if (id % 1'000 == 0
            && logged_with(log_file(), "session_disconnect", {"\"reason\":\"slow_client\""}, 0ms)) {
            break;
        }
    }
    ASSERT_TRUE(logged_with(log_file(), "session_disconnect",
                            {"\"session\":1", "\"reason\":\"slow_client\""}))
        << text_of(log_file());
    EXPECT_TRUE(metrics_say("oeme_gateway_dropped_slow_total 1\n"));
    EXPECT_TRUE(metrics_say("oeme_gateway_cancels_on_disconnect_total 1\n"));
    ASSERT_NO_FATAL_FAILURE(expect_the_ask_cancelled());
}

class IdleLinkGateway : public GatewayLinkFault {
protected:
    void configure(config::NodeConfig& config) override { config.gateway_idle_timeout_ms = 1'500; }
};

TEST_F(IdleLinkGateway, AStallShorterThanTheIdleTimeoutKeepsTheSessionAndALongerOneDropsIt) {
    ASSERT_NO_FATAL_FAILURE(start());
    FaultProxy relay{"127.0.0.1", gateway};
    auto maker = logged_in(relay.port(), 1);
    ASSERT_NE(maker, nullptr);
    ASSERT_NO_FATAL_FAILURE(rest_an_ask(*maker));
    const auto beat_for = [&maker](std::chrono::milliseconds span) {
        const auto until = std::chrono::steady_clock::now() + span;
        while (std::chrono::steady_clock::now() < until) {
            static_cast<void>(maker->heartbeat());
            static_cast<void>(maker->next(100ms));
        }
    };

    // A third of the idle timeout.
    relay.stall();
    beat_for(500ms);
    relay.resume();
    beat_for(300ms);
    maker->place(order(2, wire::kAsk, wire::kGtc, 101, 1));
    const auto still = next_of<wire::Ack>(*maker);
    ASSERT_TRUE(still.has_value()) << text_of(log_file());
    EXPECT_EQ(still->result, 100) << wire::result_name(still->result);
    EXPECT_EQ(count_of(log_file(), "session_disconnect"), 0U) << text_of(log_file());

    relay.stall();
    const bool dropped = eventually([&] {
        static_cast<void>(maker->heartbeat());
        return logged_with(log_file(), "session_disconnect",
                           {"\"session\":1", "\"reason\":\"idle_timeout\""}, 0ms);
    });
    ASSERT_TRUE(dropped) << text_of(log_file());
    EXPECT_TRUE(metrics_say("oeme_gateway_cancels_on_disconnect_total 1\n"));
    ASSERT_NO_FATAL_FAILURE(expect_the_ask_cancelled());
}

TEST_F(GatewayLinkFault, AClientsHalfCloseIsADisconnectAndItsOrdersAreCancelled) {
    ASSERT_NO_FATAL_FAILURE(start());
    FaultProxy relay{"127.0.0.1", gateway};
    auto maker = logged_in(relay.port(), 1);
    ASSERT_NE(maker, nullptr);
    ASSERT_NO_FATAL_FAILURE(rest_an_ask(*maker));

    relay.half_close(Way::TO_TARGET);
    ASSERT_TRUE(logged_with(log_file(), "session_disconnect",
                            {"\"session\":1", "\"reason\":\"closed_by_client\""}))
        << text_of(log_file());
    EXPECT_TRUE(metrics_say("oeme_gateway_cancels_on_disconnect_total 1\n"));
    ASSERT_NO_FATAL_FAILURE(expect_the_ask_cancelled());
    EXPECT_TRUE(eventually([&maker] {
        static_cast<void>(maker->next(50ms));
        return maker->connection().closed();
    }));
}

} // namespace
} // namespace oeme::app
