// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/admin.hpp"
#include "oeme/app/host_check.hpp"
#include "oeme/app/live_settings.hpp"
#include "oeme/app/systemd.hpp"

#include "oeme/config/settings.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/gateway/sessions.hpp"
#include "oeme/gateway/trade_history.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <optional>
#include <ranges>
#include <string>

namespace oeme::app {
namespace {

constexpr auto kSuccess = static_cast<std::int32_t>(core::CommandResultCode::SUCCESS);

TEST(LiveSettings, TheRowsSetLiveAreExactlyTheOnesTheNodeApplies) {
    std::vector<std::string_view> live;
    for (const config::Setting& row : config::settings()) {
        if (row.klass == config::SettingClass::LIVE) {
            live.push_back(row.path);
        }
    }
    std::vector<std::string_view> applied{applied_live().begin(), applied_live().end()};
    std::ranges::sort(live);
    std::ranges::sort(applied);
    EXPECT_EQ(live, applied);
}

TEST(LiveSettings, ALiveRowChangesAndSaysWhatItWas) {
    config::NodeConfig live;
    live.stall_s = 20;
    const SettingChange change = change_setting(live, "node.stall_s=5");
    EXPECT_EQ(change.result, kSuccess) << change.text;
    EXPECT_EQ(change.path, "node.stall_s");
    EXPECT_EQ(live.stall_s, 5);
    EXPECT_NE(change.text.find("was 20"), std::string::npos) << change.text;
}

TEST(LiveSettings, APathAloneIsAnsweredWithItsValueAndClassAndChangesNothing) {
    config::NodeConfig live;
    live.snapshot_keep = 7;
    const SettingChange change = change_setting(live, "snapshot.keep");
    EXPECT_EQ(change.result, kSuccess);
    EXPECT_TRUE(change.path.empty());
    EXPECT_NE(change.text.find("snapshot.keep = 7 (live)"), std::string::npos) << change.text;
    EXPECT_EQ(live.snapshot_keep, 7);
}

TEST(LiveSettings, ARestartRowIsRefusedWithItsClass) {
    config::NodeConfig live;
    const std::int64_t was = live.gateway_port;
    const SettingChange change = change_setting(live, "gateway.port=9000");
    EXPECT_NE(change.result, kSuccess);
    EXPECT_TRUE(change.path.empty());
    EXPECT_NE(change.text.find("is restart"), std::string::npos) << change.text;
    EXPECT_EQ(live.gateway_port, was);
}

TEST(LiveSettings, AValueOutOfRangeOrNotANumberOrNoSuchRowChangesNothing) {
    config::NodeConfig live;
    live.stall_s = 20;
    for (const char* text : {"node.stall_s=0", "node.stall_s=abc", "node.stall=3", "=3"}) {
        const SettingChange change = change_setting(live, text);
        EXPECT_NE(change.result, kSuccess) << text;
        EXPECT_TRUE(change.path.empty()) << text;
    }
    EXPECT_EQ(live.stall_s, 20);
}

TEST(LiveSettings, TheAdminClientTimeoutIsLiveFromAHundredMillisecondsToAnHour) {
    config::NodeConfig live;
    EXPECT_EQ(live.admin_client_timeout_ms, 10'000);
    const SettingChange change = change_setting(live, "admin.client_timeout_ms=300");
    EXPECT_EQ(change.result, kSuccess) << change.text;
    EXPECT_EQ(change.path, "admin.client_timeout_ms");
    EXPECT_EQ(live.admin_client_timeout_ms, 300);
    EXPECT_NE(std::ranges::find(applied_live(), std::string_view{"admin.client_timeout_ms"}),
              applied_live().end());
    for (const char* text : {"admin.client_timeout_ms=99", "admin.client_timeout_ms=3600001"}) {
        EXPECT_NE(change_setting(live, text).result, kSuccess) << text;
    }
    EXPECT_EQ(live.admin_client_timeout_ms, 300);
}

TEST(LiveSettings, UnderTheProductionProfileAnAdjustLimitOfZeroIsRefused) {
    config::NodeConfig live;
    live.profile = "production";
    live.admin = true;
    live.admin_adjust_limit = 1'000;
    live.admin_operators = "/etc/oeme/operators";
    ASSERT_TRUE(config::validate_node(live).empty());
    const SettingChange refused = change_setting(live, "admin.adjust_limit=0");
    EXPECT_NE(refused.result, kSuccess);
    EXPECT_TRUE(refused.path.empty());
    EXPECT_NE(refused.text.find("admin.adjust_limit: 0 with the admin socket on"),
              std::string::npos)
        << refused.text;
    EXPECT_EQ(live.admin_adjust_limit, 1'000);
    EXPECT_EQ(change_setting(live, "admin.adjust_limit=5").result, kSuccess);
    EXPECT_EQ(live.admin_adjust_limit, 5);
    live.profile.clear();
    const SettingChange taken = change_setting(live, "admin.adjust_limit=0");
    EXPECT_EQ(taken.result, kSuccess) << taken.text;
    EXPECT_EQ(live.admin_adjust_limit, 0);
}

HostFacts good_host() {
    HostFacts facts;
    facts.online = {0, 1, 2, 3, 4, 5, 6, 7};
    facts.allowed = facts.online;
    facts.isolated = {2, 3, 4, 5};
    facts.clock = HostFacts::Clock{.synchronised = true, .max_error_us = 1'000};
    facts.journal_fs = 0xEF53;
    facts.journal_free_bytes = std::uint64_t{500} << 30;
    facts.open_files = 1'048'576;
    facts.core_bytes = ~std::uint64_t{0};
    return facts;
}

config::NodeConfig pinned_node() {
    config::NodeConfig config;
    config.journal_dir = "/var/lib/oeme";
    config.pipeline.pinned_cpus = {2, 3, 4, 5};
    config.pipeline.matching_shards = 1;
    config.pipeline.risk_shards = 1;
    return config;
}

std::size_t count(const std::vector<HostLine>& lines, HostLine::Level level) {
    return static_cast<std::size_t>(
        std::ranges::count(lines, level, [](const HostLine& line) { return line.level; }));
}

TEST(HostCheck, AGoodHostPassesEveryLine) {
    const std::vector<HostLine> lines = host_check(pinned_node(), good_host());
    EXPECT_EQ(count(lines, HostLine::Level::FAIL), 0U) << host_report(lines);
    EXPECT_EQ(count(lines, HostLine::Level::WARN), 0U) << host_report(lines);
}

TEST(HostCheck, ACpuNotOnlineOrNotAllowedFailsAndOneNotIsolatedWarns) {
    HostFacts facts = good_host();
    facts.isolated = {2, 3, 4};
    facts.allowed = {0, 1, 2, 3, 5};
    facts.online = {0, 1, 2, 3, 4};
    config::NodeConfig config = pinned_node();
    config.pipeline.pinned_cpus = {1, 2, 4, 5};
    const std::string report = host_report(host_check(config, facts));
    EXPECT_NE(report.find("WARN cpu.stages: CPU 1 is not isolated"), std::string::npos) << report;
    EXPECT_NE(report.find("FAIL cpu.stages: CPU 4 is outside"), std::string::npos) << report;
    EXPECT_NE(report.find("FAIL cpu.stages: CPU 5 is not online"), std::string::npos) << report;
    EXPECT_NE(report.find("PASS cpu.stages: CPU 2, isolated"), std::string::npos) << report;
}

TEST(HostCheck, AnUnsynchronisedClockAMemoryJournalAndANetworkOneFail) {
    HostFacts facts = good_host();
    facts.clock->synchronised = false;
    facts.journal_fs = 0x01021994;
    std::string report = host_report(host_check(pinned_node(), facts));
    EXPECT_NE(report.find("FAIL clock: not synchronised"), std::string::npos) << report;
    EXPECT_NE(report.find("FAIL journal.dir: tmpfs"), std::string::npos) << report;
    facts.journal_fs = 0x6969;
    report = host_report(host_check(pinned_node(), facts));
    EXPECT_NE(report.find("FAIL journal.dir: nfs"), std::string::npos) << report;
}

TEST(HostCheck, LittleRoomFewFilesNoCoresAndALooseClockWarn) {
    HostFacts facts = good_host();
    facts.journal_free_bytes = std::uint64_t{3} << 30;
    facts.open_files = 1'024;
    facts.core_bytes = 0;
    facts.clock->max_error_us = 250'000;
    const std::vector<HostLine> lines = host_check(pinned_node(), facts);
    EXPECT_EQ(count(lines, HostLine::Level::FAIL), 0U) << host_report(lines);
    EXPECT_EQ(count(lines, HostLine::Level::WARN), 4U) << host_report(lines);
}

TEST(HostCheck, APortAnotherProgramHoldsFailsAndAFreeOnePasses) {
    const BoundPort replication{
        .setting = "replication.port", .address = "192.0.2.2", .port = 9500};
    const BoundPort metrics{.setting = "metrics.port", .address = "192.0.2.2", .port = 9400};
    HostFacts facts = good_host();
    facts.ports = {HostFacts::Port{.port = replication, .error = "Address already in use"},
                   HostFacts::Port{.port = metrics, .error = ""}};
    config::NodeConfig standby = pinned_node();
    standby.role = "STANDBY";
    std::string report = host_report(host_check(standby, facts));
    EXPECT_NE(report.find("FAIL replication.port: 192.0.2.2:9500 cannot be bound (Address already "
                          "in use): the promotion would fail there"),
              std::string::npos)
        << report;
    EXPECT_NE(report.find("PASS metrics.port: 192.0.2.2:9400 can be bound"), std::string::npos)
        << report;

    facts.ports = {HostFacts::Port{.port = metrics, .error = "Address already in use"}};
    report = host_report(host_check(standby, facts));
    EXPECT_NE(report.find("FAIL metrics.port: 192.0.2.2:9400 cannot be bound (Address already in "
                          "use): the node would fail to start there"),
              std::string::npos)
        << report;
    facts.ports = {HostFacts::Port{.port = replication, .error = "Address already in use"}};
    report = host_report(host_check(pinned_node(), facts));
    EXPECT_NE(report.find("FAIL replication.port: 192.0.2.2:9500 cannot be bound (Address already "
                          "in use): the node would fail to start there"),
              std::string::npos)
        << report;
}

TEST(HostCheck, EachPortTheNodeBindsIsListedWithItsAddress) {
    const auto listed = [](const config::NodeConfig& config) {
        std::vector<std::string> out;
        for (const BoundPort& port : bound_ports(config)) {
            out.push_back(port.setting + " " + port.address + ":" + std::to_string(port.port));
        }
        return out;
    };
    config::NodeConfig primary;
    primary.pipeline.replication = true;
    primary.replication_address = "192.0.2.1";
    primary.replication_port = 9500;
    primary.replication_async_port = 9600;
    primary.gateway_address = "198.51.100.1";
    primary.gateway_port = 9000;
    primary.feed_address = "198.51.100.1";
    primary.feed_port = 9200;
    primary.metrics_address = "192.0.2.1";
    primary.metrics_port = 9400;
    EXPECT_EQ(listed(primary), (std::vector<std::string>{"replication.port 192.0.2.1:9500",
                                                         "replication.async_port 192.0.2.1:9600",
                                                         "gateway.port 198.51.100.1:9000",
                                                         "feed.port 198.51.100.1:9200",
                                                         "metrics.port 192.0.2.1:9400"}));
    config::NodeConfig standby = primary;
    standby.role = "STANDBY";
    EXPECT_EQ(listed(standby), listed(primary));
    primary.pipeline.replication = false;
    primary.replication_async_port = 0;
    primary.gateway_port = 0;
    primary.feed_port = 0;
    EXPECT_EQ(listed(primary), (std::vector<std::string>{"metrics.port 192.0.2.1:9400"}));
    primary.metrics_port = 0;
    EXPECT_TRUE(listed(primary).empty());
    config::NodeConfig witness = standby;
    witness.role = "WITNESS";
    witness.witness_listen_address = "192.0.2.3";
    witness.witness_port = 9300;
    EXPECT_EQ(listed(witness), (std::vector<std::string>{"witness.port 192.0.2.3:9300",
                                                         "metrics.port 192.0.2.1:9400"}));
}

TEST(HostCheck, ReadHostFindsAPortThisProcessListensOn) {
    const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    ASSERT_GE(listener, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::bind(listener, reinterpret_cast<const sockaddr*>(&where), sizeof(where)), 0);
    ASSERT_EQ(::listen(listener, 1), 0);
    socklen_t length = sizeof(where);
    ASSERT_EQ(::getsockname(listener, reinterpret_cast<sockaddr*>(&where), &length), 0);
    config::NodeConfig config;
    config.metrics_address = "127.0.0.1";
    config.metrics_port = ntohs(where.sin_port);

    HostFacts facts = read_host(config);
    ASSERT_EQ(facts.ports.size(), 1U);
    EXPECT_EQ(facts.ports[0].port.setting, "metrics.port");
    EXPECT_FALSE(facts.ports[0].error.empty());
    EXPECT_NE(host_report(host_check(config, facts)).find("FAIL metrics.port"), std::string::npos);

    ::close(listener);
    facts = read_host(config);
    ASSERT_EQ(facts.ports.size(), 1U);
    EXPECT_TRUE(facts.ports[0].error.empty()) << facts.ports[0].error;

    config.metrics_address = "not-an-address";
    facts = read_host(config);
    ASSERT_EQ(facts.ports.size(), 1U);
    EXPECT_EQ(facts.ports[0].error, "not an IPv4 address");
}

class NotifySocket {
public:
    NotifySocket() {
        static std::atomic<int> made{0};
        path_ = "/tmp/oeme-notify-" + std::to_string(::getpid()) + "-"
                + std::to_string(made.fetch_add(1));
        static_cast<void>(::unlink(path_.c_str()));
        fd_ = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        sockaddr_un where{};
        where.sun_family = AF_UNIX;
        std::memcpy(where.sun_path, path_.data(), path_.size());
        bound_ =
            fd_ >= 0 && ::bind(fd_, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) == 0;
    }
    ~NotifySocket() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
        static_cast<void>(::unlink(path_.c_str()));
    }
    NotifySocket(const NotifySocket&) = delete;
    NotifySocket& operator=(const NotifySocket&) = delete;

    [[nodiscard]] bool bound() const { return bound_; }
    [[nodiscard]] const std::string& path() const { return path_; }

    std::optional<std::string> next(std::chrono::milliseconds wait) {
        pollfd ready{.fd = fd_, .events = POLLIN, .revents = 0};
        if (::poll(&ready, 1, static_cast<int>(wait.count())) != 1) {
            return std::nullopt;
        }
        char buffer[256];
        const ssize_t got = ::recv(fd_, buffer, sizeof(buffer), 0);
        if (got < 0) {
            return std::nullopt;
        }
        return std::string{buffer, static_cast<std::size_t>(got)};
    }

private:
    std::string path_;
    int fd_ = -1;
    bool bound_ = false;
};

TEST(StartExtension, ItSaysExtendAtOnceAndAgainEachIntervalUntilItGoes) {
    using namespace std::chrono_literals;
    NotifySocket notify;
    ASSERT_TRUE(notify.bound()) << notify.path();
    const SystemdNotifier notifier{notify.path(), 0us};
    {
        const StartExtension extension{notifier, 50ms, 60s};
        EXPECT_EQ(notify.next(1s).value_or(""), "EXTEND_TIMEOUT_USEC=60000000");
        EXPECT_EQ(notify.next(1s).value_or(""), "EXTEND_TIMEOUT_USEC=60000000");
        EXPECT_EQ(notify.next(1s).value_or(""), "EXTEND_TIMEOUT_USEC=60000000");
    }
    while (notify.next(10ms).has_value()) {
    }
    EXPECT_FALSE(notify.next(200ms).has_value());
}

TEST(StartExtension, WithoutASocketItStartsNothing) {
    using namespace std::chrono_literals;
    const SystemdNotifier none{"", 0us};
    EXPECT_FALSE(none.enabled());
    const auto began = std::chrono::steady_clock::now();
    {
        const StartExtension extension{none, 10s, 60s};
    }
    EXPECT_LT(std::chrono::steady_clock::now() - began, 1s);
    EXPECT_EQ(StartExtension::message(60s), "EXTEND_TIMEOUT_USEC=60000000");
    EXPECT_EQ(StartExtension::kEvery, 10s);
    EXPECT_EQ(StartExtension::kRoom, 60s);
}

gateway::SessionConfig session(std::uint32_t id, std::int64_t account, std::uint8_t key_byte) {
    gateway::SessionConfig out;
    out.id = id;
    out.account = account;
    out.key.fill(key_byte);
    out.rate = 100;
    out.burst = 10;
    return out;
}

TEST(SessionsChange, ANewLineIsAddedAChangedKeyIsChangedAndAMissingOneRemoved) {
    const std::vector<gateway::SessionConfig> now{session(1, 101, 1), session(2, 102, 2),
                                                  session(3, 103, 3)};
    const std::vector<gateway::SessionConfig> read{session(1, 101, 1), session(2, 102, 9),
                                                   session(4, 104, 4)};
    const gateway::SessionsChange change = gateway::change_sessions(now, read);
    EXPECT_EQ(change.added, std::vector<std::uint32_t>{4});
    EXPECT_EQ(change.changed, std::vector<std::uint32_t>{2});
    EXPECT_EQ(change.removed, std::vector<std::uint32_t>{3});
    EXPECT_TRUE(change.refused.empty());
    ASSERT_EQ(change.sessions.size(), 3U);
    EXPECT_EQ(change.sessions[1].key[0], 9);
}

TEST(SessionsChange, ALineThatMovesASessionToAnotherAccountOrKindIsLeftAsItWas) {
    const std::vector<gateway::SessionConfig> now{session(1, 101, 1), session(2, 102, 2)};
    gateway::SessionConfig copy = session(2, 102, 2);
    copy.role = gateway::SessionRole::DROP_COPY;
    const std::vector<gateway::SessionConfig> read{session(1, 999, 5), copy};
    const gateway::SessionsChange change = gateway::change_sessions(now, read);
    EXPECT_EQ(change.refused.size(), 2U);
    EXPECT_TRUE(change.changed.empty());
    ASSERT_EQ(change.sessions.size(), 2U);
    EXPECT_EQ(change.sessions[0].account, 101);
    EXPECT_EQ(change.sessions[0].key[0], 1) << "the whole line is left, key too";
    EXPECT_FALSE(change.sessions[1].drop_copy());
}

wire::TradeRecord trade(std::int64_t id) {
    return wire::TradeRecord{.trade_id = id, .price = 100 + id, .size = 1, .time = id};
}

TEST(TradeHistory, GivesTheTradesFromTheNumberAskedForAndSaysWhereTheyEnd) {
    gateway::TradeHistory history{10};
    for (std::int64_t id = 1; id <= 5; ++id) {
        history.record(7, trade(id));
    }
    const gateway::TradeHistory::Replay replay = history.from(7, 3);
    ASSERT_EQ(replay.trades.size(), 3U);
    EXPECT_EQ(replay.trades.front().trade_id, 3);
    EXPECT_EQ(replay.first, 3);
    EXPECT_EQ(replay.next, 6);
    const gateway::TradeHistory::Replay none = history.from(7, 9);
    EXPECT_TRUE(none.trades.empty());
    EXPECT_EQ(none.first, 9);
    EXPECT_EQ(none.next, 9);
    EXPECT_TRUE(history.from(8, 1).trades.empty()) << "another symbol's are its own";
}

TEST(TradeHistory, KeepsTheNewestAndSaysTheOlderAreGone) {
    gateway::TradeHistory history{4};
    for (std::int64_t id = 1; id <= 10; ++id) {
        history.record(7, trade(id));
    }
    const gateway::TradeHistory::Replay replay = history.from(7, 1);
    ASSERT_EQ(replay.trades.size(), 4U);
    EXPECT_EQ(replay.first, 7) << "1 to 6 are no longer held";
    EXPECT_EQ(replay.next, 11);
    for (std::size_t i = 0; i < replay.trades.size(); ++i) {
        EXPECT_EQ(replay.trades[i].trade_id, 7 + static_cast<std::int64_t>(i));
    }
}

TEST(TradeHistory, GivesAtMostWhatOneRequestMaySendAndWhereToAskNext) {
    gateway::TradeHistory history{10};
    for (std::int64_t id = 1; id <= 8; ++id) {
        history.record(7, trade(id));
    }
    const gateway::TradeHistory::Replay page = history.from(7, 2, 3);
    ASSERT_EQ(page.trades.size(), 3U);
    EXPECT_EQ(page.trades.front().trade_id, 2);
    EXPECT_EQ(page.trades.back().trade_id, 4);
    EXPECT_EQ(page.first, 2);
    EXPECT_EQ(page.next, 5) << "the first held and not given";
    const gateway::TradeHistory::Replay second = history.from(7, page.next, 3);
    ASSERT_EQ(second.trades.size(), 3U);
    EXPECT_EQ(second.first, 5);
    EXPECT_EQ(second.next, 8);
    const gateway::TradeHistory::Replay last = history.from(7, second.next, 3);
    ASSERT_EQ(last.trades.size(), 1U);
    EXPECT_EQ(last.first, 8);
    EXPECT_EQ(last.next, 9) << "all held were given: the next trade's number";
    EXPECT_EQ(history.from(7, 6, 3).next, 9);
}

TEST(TradeHistory, APageOfNoneGivesNothingAndStillSaysWhereToAsk) {
    gateway::TradeHistory history{10};
    for (std::int64_t id = 1; id <= 4; ++id) {
        history.record(7, trade(id));
    }
    const gateway::TradeHistory::Replay none = history.from(7, 2, 0);
    EXPECT_TRUE(none.trades.empty());
    EXPECT_EQ(none.next, 2);
    EXPECT_EQ(none.first, 2);
    const gateway::TradeHistory::Replay past = history.from(7, 9, 3);
    EXPECT_TRUE(past.trades.empty());
    EXPECT_EQ(past.next, 9);
}

TEST(AdminAuctionActions, BecomeTheirCommands) {
    using core::OrderCommandType;
    using core::SymbolStatus;
    const auto commands = [](wire::AdminRequest request) {
        request.symbol = 241;
        return AdminServer::commands_of(request, 5);
    };

    auto out = commands({.action = wire::AdminAction::AUCTION_START});
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].command, OrderCommandType::SET_SYMBOL_STATUS);
    EXPECT_EQ(out[0].symbol, 241);
    EXPECT_EQ(out[0].size, core::to_code(SymbolStatus::AUCTION));
    EXPECT_EQ(out[0].timestamp, 5);

    out = commands({.action = wire::AdminAction::UNCROSS, .value = 0});
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].command, OrderCommandType::UNCROSS);
    EXPECT_EQ(out[0].size, core::to_code(SymbolStatus::TRADING));
    out = commands({.action = wire::AdminAction::UNCROSS, .value = 1});
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].size, core::to_code(SymbolStatus::AUCTION));
    EXPECT_TRUE(commands({.action = wire::AdminAction::UNCROSS, .value = 2}).empty());

    out = commands(
        {.action = wire::AdminAction::VOLATILITY_HALT, .uid = 60, .value = 150, .transaction = 30});
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].command, OrderCommandType::SET_VOLATILITY_HALT);
    EXPECT_EQ(out[0].price, 150);
    EXPECT_EQ(out[0].size, 30'000'000'000);
    EXPECT_EQ(out[0].order_id, 60'000'000'000);
    EXPECT_TRUE(commands({.action = wire::AdminAction::VOLATILITY_HALT, .value = 10'001}).empty());
    EXPECT_TRUE(
        commands({.action = wire::AdminAction::VOLATILITY_HALT, .value = 1, .transaction = 86'401})
            .empty());

    out = commands({.action = wire::AdminAction::DELIST_SYMBOL});
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0].command, OrderCommandType::SET_SYMBOL_STATUS);
    EXPECT_EQ(out[0].size, core::to_code(SymbolStatus::DELISTED));
    EXPECT_EQ(out[1].command, OrderCommandType::CANCEL_SYMBOL_ORDERS);
    EXPECT_EQ(out[1].symbol, 241);

    EXPECT_TRUE(commands({.action = wire::AdminAction::RELOAD_REFERENCE}).empty())
        << "answered by the node";
}

TEST(AdminAccountActions, AKillSetsTheClassBeforeItCancels) {
    using core::OrderCommandType;
    const auto out = AdminServer::commands_of(
        wire::AdminRequest{.action = wire::AdminAction::KILL, .uid = 1'001, .value = 7}, 5);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0].command, OrderCommandType::SET_ACCOUNT_CLASS);
    EXPECT_EQ(out[0].uid, 1'001);
    EXPECT_EQ(out[0].size, 7);
    EXPECT_EQ(out[1].command, OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(out[1].uid, 1'001);
    for (const core::OrderCommand& cmd : out) {
        EXPECT_EQ(cmd.timestamp, 5);
    }
}

TEST(AdminAccountActions, AKillWithoutAClassToPutTheAccountInSendsNothing) {
    for (const std::int64_t value : {std::int64_t{0}, std::int64_t{-3}}) {
        EXPECT_TRUE(
            AdminServer::commands_of(
                wire::AdminRequest{.action = wire::AdminAction::KILL, .uid = 1'001, .value = value},
                5)
                .empty())
            << value << ": not even the cancel";
    }
    const auto cancel = AdminServer::commands_of(
        wire::AdminRequest{.action = wire::AdminAction::CANCEL_ACCOUNT_ORDERS, .uid = 1'001}, 5);
    ASSERT_EQ(cancel.size(), 1U);
    EXPECT_EQ(cancel[0].command, core::OrderCommandType::CANCEL_ACCOUNT_ORDERS);
}

TEST(AdminVenueActions, HaltAllAndResumeAllAreTheNodesToAnswer) {
    EXPECT_EQ(static_cast<std::uint16_t>(wire::AdminAction::HALT_ALL), 51);
    EXPECT_EQ(static_cast<std::uint16_t>(wire::AdminAction::RESUME_ALL), 52);
    for (const wire::AdminAction action :
         {wire::AdminAction::HALT_ALL, wire::AdminAction::RESUME_ALL}) {
        EXPECT_TRUE(AdminServer::commands_of(wire::AdminRequest{.action = action, .symbol = 241}, 5)
                        .empty())
            << static_cast<int>(action);
    }
}

} // namespace
} // namespace oeme::app
