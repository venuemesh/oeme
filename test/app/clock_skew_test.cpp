// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"

#include "oeme/client/client.hpp"

#include "oeme/core/common/failpoint.hpp"
#include "oeme/core/replication/replication.hpp"

#include "support/ports.hpp"
#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::app {
namespace {

#if OEME_FAILPOINTS

using namespace std::chrono_literals;
using Running = oeme::test::RunningNode;

constexpr std::chrono::milliseconds kWait{30'000};
constexpr std::int32_t kSpot = 240;
constexpr std::int64_t kHour = 3'600'000'000'000;

config::ReferenceData reference() {
    config::ReferenceData data;
    config::ReferenceSymbol spot;
    spot.spec = core::CoreSymbolSpecification{.base_scale_k = 1,
                                              .quote_scale_k = 1,
                                              .taker_fee = 2,
                                              .maker_fee = 1,
                                              .symbol_id = kSpot,
                                              .base_currency = 11,
                                              .quote_currency = 15};
    data.symbols.push_back(spot);
    data.accounts.push_back(config::ReferenceAccounts{.uid = 100, .count = 1});
    for (const std::int32_t currency : {11, 15}) {
        data.deposits.push_back(config::ReferenceDeposit{
            .uid = 100, .count = 1, .currency = currency, .amount = 1'000'000});
    }
    return data;
}

std::string text_of(const std::filesystem::path& file) {
    std::ifstream in{file};
    std::stringstream text;
    text << in.rdbuf();
    return text.str();
}

std::int64_t wall_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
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

struct FailpointsCleared {
    FailpointsCleared() { core::failpoint::clear_all(); }
    ~FailpointsCleared() { core::failpoint::clear_all(); }
    FailpointsCleared(const FailpointsCleared&) = delete;
    FailpointsCleared& operator=(const FailpointsCleared&) = delete;
};

struct Pair {
    config::NodeConfig p;
    config::NodeConfig s;
};

Pair gateway_pair(const std::filesystem::path& folder) {
    Pair pair;
    config::NodeConfig& p = pair.p;
    p.core.risk.margin_trading_enabled = true;
    p.core.matching.margin_trading_enabled = true;
    p.pipeline.matching_shards = 2;
    p.pipeline.journaling_enabled = true;
    p.pipeline.group_commit = true;
    p.pipeline.ring_buffer_size = 1'024;
    p.pipeline.msgs_in_group_limit = 64;
    p.pipeline.replication = true;
    p.pipeline.replica_on_loss = core::Replicator::Config::OnLoss::DEGRADE;
    p.pipeline.replica_loss_timeout = 200ms;
    p.journal_dir = (folder / "p").string();
    p.snapshot_interval_s = 0;
    p.balance_report_s = 0;
    p.replication_probe_s = 0;
    p.futures_mark_ms = 0;
    p.replication_port = oeme::test::reserve_port();
    p.tick_ms = 20;
    p.gateway_address = "127.0.0.1";
    p.gateway_port = oeme::test::reserve_port();
    p.gateway_sessions = one_session_file(folder);
    pair.s = p;
    config::NodeConfig& s = pair.s;
    s.role = "STANDBY";
    s.node_id = 2;
    s.journal_dir = (folder / "s").string();
    s.replication_port = oeme::test::reserve_port();
    s.gateway_port = oeme::test::reserve_port();
    s.standby_of = "127.0.0.1:" + std::to_string(p.replication_port);
    return pair;
}

std::unique_ptr<client::Session> session_at(std::uint16_t port) {
    std::string error;
    auto connection = client::Connection::open("127.0.0.1", port, error);
    EXPECT_NE(connection, nullptr) << error;
    if (connection == nullptr) {
        return nullptr;
    }
    return std::make_unique<client::Session>(std::move(connection), 1, one_session_key());
}

template <class M>
std::optional<M> next_of(client::Session& session) {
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

std::optional<double> gauge_of(const std::string& text, const std::string& name) {
    const std::string key = "\n" + name + " ";
    const std::size_t at = text.find(key);
    if (at == std::string::npos) {
        return std::nullopt;
    }
    return std::stod(text.substr(at + key.size()));
}

wire::NewOrder bid(std::int64_t cl_ord_id, std::int64_t price, std::int64_t expire_time) {
    return wire::NewOrder{.cl_ord_id = cl_ord_id,
                          .symbol = kSpot,
                          .side = wire::kBid,
                          .type = wire::kGtc,
                          .price = price,
                          .size = 1,
                          .reserve_price = price,
                          .expire_time = expire_time};
}

TEST(ClockSkew, APromotedStandbyWhoseClockLagsKeepsBookTimeAndTellsAClientBackOfTheGap) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"skew_behind"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    Pair pair = gateway_pair(folder.path());
    pair.s.metrics_port = oeme::test::reserve_port();
    auto primary = std::make_unique<Running>(pair.p, reference(), plog);
    ASSERT_TRUE(primary->logged("gateway_listening")) << text_of(plog);
    Running standby{pair.s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);

    std::int64_t first_acked_at = 0;
    std::int64_t expired_at = 0;
    std::int64_t expired_id = 0;
    std::int64_t resting_id = 0;
    std::uint64_t seen = 0;
    std::uint64_t last_sent = 0;
    {
        auto c = session_at(primary->node().gateway_port());
        ASSERT_NE(c, nullptr);
        ASSERT_TRUE(c->login(kWait).accepted);
        const std::int64_t soon = wall_ns() + 300'000'000;
        c->place(bid(1, 5, soon));
        const auto acked = next_of<wire::Ack>(*c);
        ASSERT_TRUE(acked.has_value());
        ASSERT_EQ(acked->result, 100) << wire::result_name(acked->result);
        first_acked_at = acked->time;
        const auto expired = next_of<wire::OrderDone>(*c);
        ASSERT_TRUE(expired.has_value());
        EXPECT_EQ(expired->why, wire::Why::EXPIRED);
        EXPECT_EQ(expired->order_id, c->order_id(1));
        EXPECT_GE(expired->time, soon) << "expired before its end";
        expired_at = expired->time;
        expired_id = c->order_id(1);
        c->place(bid(2, 6, 0));
        const auto rests = next_of<wire::Ack>(*c);
        ASSERT_TRUE(rests.has_value());
        ASSERT_EQ(rests->result, 100) << wire::result_name(rests->result);
        resting_id = c->order_id(2);
        seen = c->last_seen();
        last_sent = c->next_client_seq() - 1;
    }
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(slog);

    core::failpoint::set_wall_clock_offset_ns(-kHour);
    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("gateway_listening")) << text_of(slog);
    EXPECT_TRUE(standby.logged("clock_behind", 0ms)) << text_of(slog);
    const std::optional<double> held =
        gauge_of(scrape(pair.s.metrics_port), "oeme_clock_held_seconds");
    ASSERT_TRUE(held.has_value());
    EXPECT_GT(*held, 3'000.0) << "about the hour its clock is behind";

    auto c = session_at(standby.node().gateway_port());
    ASSERT_NE(c, nullptr);
    c->set_client_seq(last_sent);
    const client::LoginOutcome outcome = c->login(kWait, seen);
    ASSERT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
    EXPECT_GT(outcome.accepted_as.next_out_seq, seen) << "the new start numbered below the old one";
    EXPECT_EQ(outcome.accepted_as.flags & wire::kLoginGap, wire::kLoginGap);
    EXPECT_LE(outcome.accepted_as.replay_from, outcome.accepted_as.next_out_seq);

    ASSERT_TRUE(c->history_request(1, 0));
    bool first_acked = false;
    bool resting_acked = false;
    std::size_t expiries = 0;
    while (true) {
        const auto frame = c->next(kWait);
        ASSERT_TRUE(frame.has_value()) << "no REQUEST_DONE for the history";
        if (const auto done = wire::as<wire::RequestDone>(*frame); done && done->request == 1) {
            break;
        }
        if (const auto ack = wire::as<wire::Ack>(*frame)) {
            if (ack->order_id == expired_id) {
                first_acked = true;
                EXPECT_EQ(ack->time, first_acked_at);
            }
            resting_acked = resting_acked || ack->order_id == resting_id;
        }
        if (const auto gone = wire::as<wire::OrderDone>(*frame);
            gone && gone->order_id == expired_id) {
            ++expiries;
            EXPECT_EQ(gone->why, wire::Why::EXPIRED);
            EXPECT_EQ(gone->time, expired_at);
        }
    }
    EXPECT_TRUE(first_acked);
    EXPECT_TRUE(resting_acked);
    EXPECT_EQ(expiries, 1U);

    ASSERT_TRUE(c->state_request(2));
    std::vector<std::int64_t> open;
    while (true) {
        const auto frame = c->next(kWait);
        ASSERT_TRUE(frame.has_value()) << "no REQUEST_DONE for the state";
        if (const auto done = wire::as<wire::RequestDone>(*frame); done && done->request == 2) {
            break;
        }
        if (const auto status = wire::as<wire::OrderStatus>(*frame)) {
            open.push_back(status->order_id);
        }
    }
    EXPECT_EQ(open, std::vector<std::int64_t>{resting_id});

    c->place(bid(3, 5, expired_at));
    const auto late = next_of<wire::Ack>(*c);
    ASSERT_TRUE(late.has_value());
    EXPECT_EQ(late->result, 100) << wire::result_name(late->result);
    const auto refused = next_of<wire::OrderDone>(*c);
    ASSERT_TRUE(refused.has_value()) << text_of(slog);
    EXPECT_EQ(refused->order_id, c->order_id(3));
    EXPECT_EQ(refused->why, wire::Why::NOT_PUT_IN) << "rested in a book whose time went back";
    EXPECT_EQ(refused->reason, static_cast<std::uint8_t>(core::RejectReason::EXPIRED));
    EXPECT_GE(late->time, expired_at) << "a stamp went back across the failover";
    EXPECT_GE(late->time, first_acked_at);
    EXPECT_LT(late->time, wall_ns()) << "held at a stamp the old primary made, not ahead of it";

    EXPECT_GE(late->out_seq, outcome.accepted_as.next_out_seq);
    ASSERT_TRUE(c->resend(late->out_seq));
    bool sent_again = false;
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (!sent_again && std::chrono::steady_clock::now() < deadline) {
        const auto frame = c->next(200ms);
        if (!frame) {
            continue;
        }
        const auto numbered = client::out_seq_of(*frame);
        sent_again = numbered.has_value() && *numbered == late->out_seq
                     && (wire::header_of(frame->data()).flags & wire::kSentAgain) != 0
                     && wire::as<wire::Ack>(*frame).has_value();
    }
    EXPECT_TRUE(sent_again);
    EXPECT_EQ(standby.stop(), kExitStopped);
}

TEST(ClockSkew, APromotedStandbyWhoseClockLeadsExpiresAnOrderNoEarlierThanItsEndLessTheLead) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"skew_ahead"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    const Pair pair = gateway_pair(folder.path());
    auto primary = std::make_unique<Running>(pair.p, reference(), plog);
    ASSERT_TRUE(primary->logged("gateway_listening")) << text_of(plog);
    Running standby{pair.s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    EXPECT_EQ(primary->stop(), kExitStopped);
    primary.reset();
    ASSERT_TRUE(standby.logged("primary_lost")) << text_of(slog);

    constexpr std::int64_t kLead = 3'000'000'000;
    core::failpoint::set_wall_clock_offset_ns(kLead);
    standby.signals().promote.store(true);
    ASSERT_TRUE(standby.logged("gateway_listening")) << text_of(slog);
    auto c = session_at(standby.node().gateway_port());
    ASSERT_NE(c, nullptr);
    ASSERT_TRUE(c->login(kWait).accepted);

    const std::int64_t ends = wall_ns() + 6'000'000'000;
    c->place(bid(1, 5, ends));
    const auto acked = next_of<wire::Ack>(*c);
    ASSERT_TRUE(acked.has_value());
    ASSERT_EQ(acked->result, 100) << wire::result_name(acked->result);
    const auto expired = next_of<wire::OrderDone>(*c);
    const std::int64_t told_at = wall_ns();
    ASSERT_TRUE(expired.has_value());
    EXPECT_EQ(expired->why, wire::Why::EXPIRED);
    EXPECT_GE(told_at, ends - kLead) << "expired earlier than its end less the clock's lead";
    EXPECT_GE(expired->time, ends);
    EXPECT_FALSE(standby.logged("clock_behind", 0ms)) << text_of(slog);
    EXPECT_EQ(standby.stop(), kExitStopped);
}

TEST(ClockSkew, AStandbyComparesItsClockWithEachStampOfThePrimary) {
    const FailpointsCleared cleared;
    oeme::test::TempFolder folder{"skew_gauge"};
    const auto plog = folder.path() / "plog";
    const auto slog = folder.path() / "slog";
    Pair pair = gateway_pair(folder.path());
    pair.p.tick_ms = 0;
    pair.s.tick_ms = 0;
    pair.p.metrics_port = oeme::test::reserve_port();
    pair.s.metrics_port = oeme::test::reserve_port();
    std::atomic<core::PipelinedExchangeCore*> engine{nullptr};
    NodeHooks hooks;
    hooks.serving = [&engine](core::PipelinedExchangeCore& serving, std::uint64_t) {
        engine.store(&serving);
    };
    auto primary = std::make_unique<Running>(pair.p, reference(), plog, std::move(hooks));
    ASSERT_TRUE(primary->logged("serving")) << text_of(plog);
    Running standby{pair.s, {}, slog};
    ASSERT_TRUE(primary->logged("standby_whole")) << text_of(plog) << "\n" << text_of(slog);
    ASSERT_NE(engine.load(), nullptr);

    const std::string own = scrape(pair.p.metrics_port);
    EXPECT_FALSE(gauge_of(own, "oeme_clock_skew_seconds").has_value()) << own;
    EXPECT_EQ(gauge_of(own, "oeme_clock_held_seconds").value_or(-1.0), 0.0) << own;

    constexpr std::int64_t kTen = 10'000'000'000;
    const auto stamped = [&engine](std::int64_t timestamp) {
        core::OrderCommand cancel{};
        cancel.command = core::OrderCommandType::CANCEL_ORDER;
        cancel.symbol = kSpot;
        cancel.uid = 100;
        cancel.order_id = 1;
        cancel.timestamp = timestamp;
        return engine.load()->await(engine.load()->submit_client(cancel));
    };
    const auto skew_within = [&pair](double low, double high) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        std::optional<double> skew;
        while (std::chrono::steady_clock::now() < deadline) {
            skew = gauge_of(scrape(pair.s.metrics_port), "oeme_clock_skew_seconds");
            if (skew.has_value() && *skew > low && *skew < high) {
                return ::testing::AssertionSuccess();
            }
            std::this_thread::sleep_for(20ms);
        }
        return ::testing::AssertionFailure()
               << "skew " << (skew.has_value() ? std::to_string(*skew) : "absent") << ", not in ("
               << low << ", " << high << ")";
    };

    ASSERT_TRUE(stamped(wall_ns() + kTen));
    EXPECT_TRUE(skew_within(-11.0, -8.0));
    ASSERT_TRUE(stamped(wall_ns() - kTen));
    EXPECT_TRUE(skew_within(8.0, 11.0));
    EXPECT_EQ(primary->stop(), kExitStopped);
    EXPECT_EQ(standby.stop(), kExitStopped);
}

void restart_behind_then_ahead(bool replicated, const std::string& name) {
    oeme::test::TempFolder folder{name};
    config::NodeConfig p = gateway_pair(folder.path()).p;
    p.pipeline.replication = replicated;
    p.replication_restart_wait_s = 0;
    p.replication_restart_alone = true;
    const auto first = folder.path() / "plog1";
    const auto behind = folder.path() / "plog2";
    const auto ahead = folder.path() / "plog3";
    const auto fresh_ports = [&p] {
        p.gateway_port = oeme::test::reserve_port();
        p.metrics_port = oeme::test::reserve_port();
    };

    std::int64_t acked_at = 0;
    std::uint64_t seen = 0;
    std::uint64_t last_sent = 0;
    fresh_ports();
    {
        Running primary{p, reference(), first};
        ASSERT_TRUE(primary.logged("gateway_listening")) << text_of(first);
        auto c = session_at(primary.node().gateway_port());
        ASSERT_NE(c, nullptr);
        ASSERT_TRUE(c->login(kWait).accepted);
        c->place(bid(1, 5, 0));
        const auto acked = next_of<wire::Ack>(*c);
        ASSERT_TRUE(acked.has_value());
        ASSERT_EQ(acked->result, 100) << wire::result_name(acked->result);
        acked_at = acked->time;
        seen = c->last_seen();
        last_sent = c->next_client_seq() - 1;
        EXPECT_EQ(primary.stop(), kExitStopped);
    }

    core::failpoint::clear_all();
    core::failpoint::set_wall_clock_offset_ns(-kHour);
    fresh_ports();
    {
        Running primary{p, config::ReferenceData{}, behind};
        ASSERT_TRUE(primary.logged("gateway_listening")) << text_of(behind);
        ASSERT_TRUE(primary.logged("recovered", 0ms)) << text_of(behind);
        EXPECT_EQ(primary.logged("restarting_alone", 0ms), replicated) << text_of(behind);
        EXPECT_TRUE(primary.logged("clock_behind", 0ms)) << text_of(behind);
        const std::optional<double> held =
            gauge_of(scrape(p.metrics_port), "oeme_clock_held_seconds");
        ASSERT_TRUE(held.has_value());
        EXPECT_GT(*held, 3'000.0) << "about the hour its clock is behind";

        auto c = session_at(primary.node().gateway_port());
        ASSERT_NE(c, nullptr);
        c->set_client_seq(last_sent);
        const client::LoginOutcome outcome = c->login(kWait, seen);
        ASSERT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
        EXPECT_GT(outcome.accepted_as.next_out_seq, seen) << "the new start numbered below the old";
        c->place(bid(2, 6, 0));
        const auto acked = next_of<wire::Ack>(*c);
        ASSERT_TRUE(acked.has_value());
        EXPECT_EQ(acked->result, 100) << wire::result_name(acked->result);
        EXPECT_GE(acked->time, acked_at) << "a stamp went back across the restart";
        EXPECT_LT(acked->time, wall_ns()) << "held at a stamp the first run made, not ahead of it";
        EXPECT_EQ(primary.stop(), kExitStopped);
    }

    core::failpoint::clear_all();
    core::failpoint::set_wall_clock_offset_ns(3'000'000'000);
    fresh_ports();
    Running primary{p, config::ReferenceData{}, ahead};
    ASSERT_TRUE(primary.logged("gateway_listening")) << text_of(ahead);
    ASSERT_TRUE(primary.logged("recovered", 0ms)) << text_of(ahead);
    EXPECT_FALSE(primary.logged("clock_behind", 0ms)) << text_of(ahead);
    const std::string metrics = scrape(p.metrics_port);
    EXPECT_EQ(gauge_of(metrics, "oeme_clock_held_seconds").value_or(-1.0), 0.0) << metrics;
    EXPECT_EQ(primary.stop(), kExitStopped);
}

TEST(ClockSkew, AnUnreplicatedPrimaryRecoveringWithItsClockBehindStartsFromItsLastStamp) {
    const FailpointsCleared cleared;
    restart_behind_then_ahead(false, "skew_recover");
}

TEST(ClockSkew, AReplicatedPrimaryRestartingWithItsClockBehindStartsFromItsLastStamp) {
    const FailpointsCleared cleared;
    restart_behind_then_ahead(true, "skew_restart");
}

#else

TEST(ClockSkew, NeedsABuildWithFailpoints) {
    GTEST_SKIP() << "OEME_FAILPOINTS is off in this build: the wall clock cannot be shifted";
}

#endif

} // namespace
} // namespace oeme::app
