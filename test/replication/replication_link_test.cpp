// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/stream_feed.hpp"
#include "support/temp_folder.hpp"
#include "replication/replication_support.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <algorithm>
#include <memory>
#include <mutex>
#include <random>
#include <system_error>
#include <thread>
#include <tuple>
#include <vector>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace oeme::core {
namespace {

using namespace replication_testing;

using namespace std::chrono_literals;

bool may_busy_poll() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    const int wanted = 50;
    const bool may = ::setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &wanted, sizeof(wanted)) == 0;
    ::close(fd);
    return may;
}

bool carries(ReplicationLink& from, ReplicationLink& to) {
    const std::array<std::byte, 5> sent{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4},
                                        std::byte{5}};
    if (!from.send(sent)) {
        return false;
    }
    std::array<std::byte, 5> got{};
    std::size_t have = 0;
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (have < got.size() && std::chrono::steady_clock::now() < until) {
        const std::ptrdiff_t n = to.receive(std::span{got}.subspan(have));
        if (n < 0) {
            return false;
        }
        have += static_cast<std::size_t>(n);
    }
    return got == sent;
}

int listener_on(std::uint16_t port) {
    for (const auto& entry : std::filesystem::directory_iterator{"/proc/self/fd"}) {
        const int fd = std::stoi(entry.path().filename().string());
        int listening = 0;
        socklen_t size = sizeof(listening);
        sockaddr_in where{};
        socklen_t length = sizeof(where);
        if (::getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &listening, &size) == 0 && listening != 0
            && ::getsockname(fd, reinterpret_cast<sockaddr*>(&where), &length) == 0
            && where.sin_family == AF_INET && ntohs(where.sin_port) == port) {
            return fd;
        }
    }
    return -1;
}

TEST(TcpEndpoint, AnAcceptThatFindsTheConnectionGoneDoesNotBlock) {
    // The poll-then-accept4 race cannot be timed: the connection is taken from under the endpoint.
    TcpEndpoint endpoint{0, "127.0.0.1"};
    const int listener = listener_on(endpoint.port());
    ASSERT_GE(listener, 0);
    EXPECT_NE(::fcntl(listener, F_GETFL) & O_NONBLOCK, 0) << "the listener blocks";

    std::unique_ptr<ReplicationLink> client = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(client, nullptr);
    pollfd ready{.fd = listener, .events = POLLIN, .revents = 0};
    ASSERT_EQ(::poll(&ready, 1, 5'000), 1);
    const int taken = ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
    ASSERT_GE(taken, 0);
    ::close(taken);

    std::atomic<bool> returned{false};
    std::thread empty{[&] {
        errno = 0;
        const int none = ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
        EXPECT_LT(none, 0);
        EXPECT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK) << errno;
        returned.store(true);
    }};
    wait_until([&] { return returned.load(); }, 5s);
    const bool in_time = returned.load();
    std::unique_ptr<ReplicationLink> release;
    if (!in_time) {
        release = tcp_connect("127.0.0.1", endpoint.port());
    }
    empty.join();
    EXPECT_TRUE(in_time) << "an accept on the empty queue waited";
    EXPECT_EQ(endpoint.accept(0ms), nullptr);
}

TEST(TcpTuning, ALinkNotAskedToBusyPollDoesNot) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    std::unique_ptr<ReplicationLink> near = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(near, nullptr);
    std::unique_ptr<ReplicationLink> far = endpoint.accept(5s);
    ASSERT_NE(far, nullptr);
    EXPECT_EQ(near->busy_poll(), 0us);
    EXPECT_EQ(far->busy_poll(), 0us);
}

TEST(TcpTuning, EachEndBusyPollsAsItWasToldWhereTheProcessMay) {
    if (!may_busy_poll()) {
        GTEST_SKIP() << "this kernel does not busy-poll";
    }
    TcpEndpoint endpoint{0, "127.0.0.1", TcpTuning{.busy_poll = 50us}};
    std::unique_ptr<ReplicationLink> near =
        tcp_connect("127.0.0.1", endpoint.port(), 0ms, TcpTuning{.busy_poll = 40us});
    ASSERT_NE(near, nullptr);
    std::unique_ptr<ReplicationLink> far = endpoint.accept(5s);
    ASSERT_NE(far, nullptr);
    EXPECT_EQ(far->busy_poll(), 50us);
    EXPECT_EQ(near->busy_poll(), 40us);
    EXPECT_TRUE(carries(*near, *far));
    EXPECT_TRUE(carries(*far, *near));
}

TEST(Replication, OverFrameLinksThatLoseRepeatAndReorder) {
    auto [a, b] =
        memory_frame_ports(FrameFaults{.drop = 0.01, .repeat = 0.01, .reorder = 0.01, .seed = 3});
    FrameHub primary_hub{std::move(a)};
    FrameHub standby_hub{std::move(b)};
    std::unique_ptr<ReplicationEndpoint> endpoint = primary_hub.listen();
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, *endpoint, Shape{2, 2});
    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    primary->start();
    std::unique_ptr<ReplicationLink> link = standby_hub.connect(5s);
    ASSERT_NE(link, nullptr);
    standby.start(std::move(link));

    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(7, 3'000, 1'000))));
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value());
    EXPECT_TRUE(*agreed);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
    const FrameHub::Counters there = primary_hub.counters();
    const FrameHub::Counters back = standby_hub.counters();
    EXPECT_GT(there.go_backs + back.go_backs, 0U);
    EXPECT_GT(there.bytes_sent, 0U);
}

TEST(CatchUp, AStandbyThatHasNotSaidHelloDoesNotHoldTheAnswers) {
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 1},
                     PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms, &clock);
    primary->start();
    run_clock_until(clock, [&] { return primary->replicator()->degraded(); }, 10ms);
    ASSERT_TRUE(primary->replicator()->degraded());
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    std::unique_ptr<ReplicationLink> silent = endpoint.connect();
    std::this_thread::sleep_for(50ms);
    const std::int64_t answered = send_all(*primary, feed, trading_stream(31, 2'000, 1'000));
    wait_until([&] { return primary->stage_positions().results >= answered; }, 5s);
    ASSERT_GE(primary->stage_positions().results, answered)
        << "the answers waited for the standby's HELLO";
    clock.advance(1'900ms);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(32, 200, 1'000))));
    EXPECT_EQ(primary->replicator()->counters().refused, 0U) << "refused before its deadline";

    run_clock_until(clock, [&] { return primary->replicator()->counters().refused > 0; });
    EXPECT_EQ(primary->replicator()->counters().refused, 1U);
    EXPECT_EQ(primary->replicator()->counters().connections, 0U);
    auto standby_core = make_standby_core(Shape{1, 1});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    wait_until([&] { return primary->replica_connected(); });
    EXPECT_TRUE(primary->replica_connected());
    wait_until([&] { return standby.applied() >= primary->claimed(); }, 10s);
    EXPECT_GE(standby.applied(), primary->claimed());
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    EXPECT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

class TricklingEndpoint final : public ReplicationEndpoint {
public:
    std::unique_ptr<ReplicationLink> accept(std::chrono::milliseconds wait) override {
        if (given_) {
            std::this_thread::sleep_for(wait);
            return nullptr;
        }
        given_ = true;
        return std::make_unique<Link>();
    }

private:
    class Link final : public ReplicationLink {
    public:
        Link() {
            encode_replication_header(
                ReplicationHeader{.type = ReplicationMessage::HELLO,
                                  .sequence = -1,
                                  .epoch = 0,
                                  .payload = static_cast<std::uint32_t>(kMaxReplicationPayload)},
                hello_.data());
        }
        bool send(std::span<const std::byte>) override { return true; }
        std::ptrdiff_t receive(std::span<std::byte> into) override {
            if (closed_ || into.empty()) {
                return closed_ ? -1 : 0;
            }
            into[0] = at_ < hello_.size() ? hello_[at_] : std::byte{0};
            ++at_;
            return 1;
        }
        void close() noexcept override { closed_ = true; }

    private:
        std::array<std::byte, kReplicationHeaderBytes> hello_{};
        std::size_t at_ = 0;
        bool closed_ = false;
    };
    bool given_ = false;
};

TEST(CatchUp, AStandbyThatTricklesItsHelloIsRefusedAtTheDeadline) {
    ManualClock clock;
    TricklingEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 1},
                     PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms, &clock);
    primary->start();
    const auto began = std::chrono::steady_clock::now();
    run_clock_until(clock, [&] { return primary->replicator()->counters().refused > 0; });
    EXPECT_EQ(primary->replicator()->counters().refused, 1U)
        << "still greeting after 10 s of real time";
    // Its 2 s on the test's clock, which runs 100 ms a real millisecond.
    EXPECT_LT(std::chrono::steady_clock::now() - began, 1s) << "the deadline was read in real time";
    EXPECT_EQ(primary->replicator()->counters().connections, 0U);
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(CatchUp, WhatAStandbySaysAfterItsHelloInTheSameWriteIsHeard) {
    oeme::test::TempFolder folder{"hello_and_more"};
    MemoryEndpoint endpoint;
    FileSnapshotStorage journal{folder.path(), "primary"};
    journal.set_max_journal_file_size(8 * 1024);
    auto primary = make_primary(journal, endpoint, Shape{1, 1},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const std::int64_t end = send_all(*primary, feed, trading_stream(81, 3'000, 1'000));
    ASSERT_TRUE(primary->await(end));
    ASSERT_GE(journal.journal_partitions(0).size(), 3U);

    std::unique_ptr<ReplicationLink> link = endpoint.connect();
    const std::vector<std::byte> bytes = hello_bytes_then(end, ReplicationMessage::RETAIN, end);
    ASSERT_TRUE(link->send(bytes));
    wait_until([&] { return primary->replicator()->counters().partitions_dropped > 0; });
    EXPECT_GT(primary->replicator()->counters().partitions_dropped, 0U)
        << "the RETAIN that came with the HELLO was lost";
    link->close();
    primary->stop();
}

} // namespace
} // namespace oeme::core
