// SPDX-License-Identifier: Apache-2.0

// Measures real time, so the binary carries the `timing` label and runs alone.

#include "replication/replication_support.hpp"

namespace oeme::core {
namespace {

using namespace replication_testing;

TEST(StandbyLost, ATcpSendTheFarEndDoesNotReadGivesUp) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    std::unique_ptr<ReplicationLink> silent = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(silent, nullptr);
    std::unique_ptr<ReplicationLink> sender = endpoint.accept(5s);
    ASSERT_NE(sender, nullptr);
    const std::vector<std::byte> chunk(std::size_t{1} << 20);
    const auto began = std::chrono::steady_clock::now();
    bool gave_up = false;
    for (int i = 0; i < 1'024 && !gave_up; ++i) {
        gave_up = !sender->send(chunk);
    }
    EXPECT_TRUE(gave_up) << "a GiB went to a reader that reads nothing";
    EXPECT_LT(std::chrono::steady_clock::now() - began, 30s);
}

TEST(StandbyLost, ATcpSendGivesUpWithinTheTimeItIsGiven) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    std::unique_ptr<ReplicationLink> silent = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(silent, nullptr);
    std::unique_ptr<ReplicationLink> sender = endpoint.accept(5s);
    ASSERT_NE(sender, nullptr);
    sender->set_send_timeout(100ms);
    const std::vector<std::byte> chunk(std::size_t{1} << 20);
    std::chrono::steady_clock::duration longest{};
    bool gave_up = false;
    for (int i = 0; i < 1'024 && !gave_up; ++i) {
        const auto began = std::chrono::steady_clock::now();
        gave_up = !sender->send(chunk);
        longest = std::max(longest, std::chrono::steady_clock::now() - began);
    }
    EXPECT_TRUE(gave_up);
    EXPECT_LT(longest, 600ms) << "a send waited longer than it was given";
    EXPECT_GE(longest, 80ms) << "a send gave up before its time";
}

TEST(StandbyLost, ATcpSendToAReaderThatTakesALittleAtATimeGivesUpWithinItsTime) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    std::unique_ptr<ReplicationLink> slow = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(slow, nullptr);
    std::unique_ptr<ReplicationLink> sender = endpoint.accept(5s);
    ASSERT_NE(sender, nullptr);
    sender->set_send_timeout(300ms);
    std::atomic<bool> done{false};
    std::thread reading{[&] {
        std::vector<std::byte> into(std::size_t{64} << 10);
        while (!done.load()) {
            static_cast<void>(slow->receive(into));
            std::this_thread::sleep_for(20ms);
        }
    }};
    const std::vector<std::byte> message(std::size_t{64} << 20);
    const auto began = std::chrono::steady_clock::now();
    const bool sent = sender->send(message);
    const auto took = std::chrono::steady_clock::now() - began;
    done.store(true);
    reading.join();
    EXPECT_FALSE(sent) << "64 MiB went at 64 KiB a read";
    EXPECT_LT(took, 1'500ms) << "the send waited longer than it was given";
}

TEST(StandbyLost, ATcpSendGivenNoTimeStillGivesUp) {
    // Zero is the socket's "for ever", so a timeout of none sets the least it can be given.
    TcpEndpoint endpoint{0, "127.0.0.1"};
    std::unique_ptr<ReplicationLink> silent = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(silent, nullptr);
    std::unique_ptr<ReplicationLink> sender = endpoint.accept(5s);
    ASSERT_NE(sender, nullptr);
    sender->set_send_timeout(0ms);
    const std::vector<std::byte> chunk(std::size_t{1} << 20);
    std::atomic<bool> gave_up{false};
    std::thread sending{[&] {
        for (int i = 0; i < 1'024 && !gave_up.load(); ++i) {
            gave_up.store(!sender->send(chunk));
        }
    }};
    wait_until([&] { return gave_up.load(); }, 10s);
    const bool in_time = gave_up.load();
    if (!in_time) {
        sender->close();
    }
    sending.join();
    EXPECT_TRUE(in_time) << "a send given no time waited for ever";
}

// Reads nothing: once 64 KiB fill the buffers, every send waits its timeout and fails.
class FullLink final : public ReplicationLink {
public:
    explicit FullLink(std::unique_ptr<ReplicationLink> inner) : inner_{std::move(inner)} {}

    bool send(std::span<const std::byte> bytes) override {
        if (room_ >= bytes.size()) {
            room_ -= bytes.size();
            return inner_->send(bytes);
        }
        std::this_thread::sleep_for(timeout_);
        return false;
    }
    std::ptrdiff_t receive(std::span<std::byte> into) override { return inner_->receive(into); }
    void close() noexcept override { inner_->close(); }
    void set_send_timeout(std::chrono::milliseconds limit) noexcept override { timeout_ = limit; }

private:
    std::unique_ptr<ReplicationLink> inner_;
    std::size_t room_ = std::size_t{64} << 10;
    std::chrono::milliseconds timeout_ = 1s;
};

class FullEndpoint final : public ReplicationEndpoint {
public:
    std::unique_ptr<ReplicationLink> connect() { return memory_.connect(); }
    std::unique_ptr<ReplicationLink> accept(std::chrono::milliseconds wait) override {
        std::unique_ptr<ReplicationLink> inner = memory_.accept(wait);
        return inner == nullptr ? nullptr : std::make_unique<FullLink>(std::move(inner));
    }

private:
    MemoryEndpoint memory_;
};

TEST(StandbyLost, ADegradingPrimaryWaitsInSendNoLongerThanItsLossTimeout) {
    FullEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 1},
                                PipelineConfig{}.replica_retained_bytes, 65'536, kDegrade, 200ms);
    std::unique_ptr<ReplicationLink> frozen = endpoint.connect();
    ASSERT_NE(frozen, nullptr);
    const std::vector<std::byte> hello = hello_bytes(-1);
    ASSERT_TRUE(frozen->send(hello));

    primary->start();
    testing::PipelinedFeed feed{*primary};
    std::atomic<bool> done{false};
    std::chrono::steady_clock::duration longest{};
    std::thread watch{[&] {
        std::int64_t replicated = -1;
        auto moved = std::chrono::steady_clock::now();
        while (!done.load()) {
            const auto at = primary->stage_positions();
            const auto now = std::chrono::steady_clock::now();
            if (at.replicated != replicated || at.durable <= at.replicated) {
                replicated = at.replicated;
                moved = now;
            }
            longest = std::max(longest, now - moved);
            std::this_thread::sleep_for(1ms);
        }
    }};
    static_cast<void>(send_all(*primary, feed, setup_stream()));
    const std::int64_t last = send_all(*primary, feed, trading_stream(26, 20'000, 1'000));
    const bool answered = primary->await(last);
    done.store(true);
    watch.join();
    ASSERT_TRUE(answered);
    EXPECT_TRUE(primary->replicator()->degraded());
    EXPECT_LT(longest, 700ms) << "the answers waited on a send longer than the loss timeout";
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Metrics, APrimaryAndItsStandbySayWhereTheyAre) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2});
    primary->set_epoch(3);
    auto standby_core = make_standby_core(Shape{1, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.epoch = 3}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(3, 3'000, 1'000))));
    std::this_thread::sleep_for(1s);
    const std::int64_t last = send_all(*primary, feed, trading_stream(4, 500, 1'000));
    ASSERT_TRUE(primary->await(last));
    wait_until([&] { return standby.applied() >= last; });
    wait_until([&] { return primary->stage_positions().durable >= last; });

    const Exposition p{primary_metrics(*primary)};
    EXPECT_TRUE(p.well_formed);
    EXPECT_EQ(p.at("oeme_sequence{stage=\"results\"}"), static_cast<double>(last));
    EXPECT_EQ(p.at("oeme_sequence{stage=\"durable\"}"), static_cast<double>(last));
    EXPECT_EQ(p.at("oeme_sequence{stage=\"replicated\"}"), static_cast<double>(last));
    EXPECT_EQ(p.at("oeme_replication_acked"), static_cast<double>(last));
    EXPECT_EQ(p.at("oeme_replication_lag_commands"), 0.0);
    EXPECT_EQ(p.at("oeme_epoch"), 3.0);
    EXPECT_EQ(p.at("oeme_replication_connected"), 1.0);
    EXPECT_EQ(p.at("oeme_replication_degraded"), 0.0);
    EXPECT_GT(p.at("oeme_replication_ack_seconds_count"), 1.0)
        << "one frame timed, and never the next";
    EXPECT_GT(p.at("oeme_replication_ack_seconds_sum"), 0.0);
    EXPECT_GT(p.at("oeme_replication_ack_max_seconds"), 0.0);
    EXPECT_LT(p.at("oeme_replication_ack_max_seconds"), 0.5)
        << "a frame timed from an older one's send";
    EXPECT_LE(p.at("oeme_replication_ack_max_seconds"), p.at("oeme_replication_ack_seconds_sum"));
    EXPECT_GE(p.at("oeme_replication_ack_seconds_sum") / p.at("oeme_replication_ack_seconds_count")
                  * 1.000001,
              p.at("oeme_replication_ack_max_seconds")
                  / p.at("oeme_replication_ack_seconds_count"));
    EXPECT_LE(p.at("oeme_replication_ack_seconds_count"), p.at("oeme_replication_acks_total"));
    EXPECT_EQ(p.at("oeme_replication_ack_duration_seconds_count"),
              p.at("oeme_replication_ack_seconds_count"));
    EXPECT_EQ(p.at("oeme_replication_ack_duration_seconds_bucket{le=\"+Inf\"}"),
              p.at("oeme_replication_ack_seconds_count"));
    EXPECT_EQ(p.at("oeme_replication_frames_total"),
              static_cast<double>(primary->replicator()->counters().messages));
    EXPECT_GT(p.at("oeme_journal_sync_seconds_count"), 0.0);
    EXPECT_EQ(p.at("oeme_journal_sync_seconds_count"),
              static_cast<double>(primary->journal_syncs()));
    EXPECT_EQ(p.at("oeme_replication_connections_total"), 1.0);

    const Exposition s{standby_metrics(standby)};
    EXPECT_TRUE(s.well_formed);
    EXPECT_EQ(s.at("oeme_standby_sequence{stage=\"applied\"}"), static_cast<double>(last));
    EXPECT_EQ(s.at("oeme_standby_sequence{stage=\"received\"}"), static_cast<double>(last));
    EXPECT_EQ(s.at("oeme_standby_replay_lag_commands"), 0.0);
    EXPECT_EQ(s.at("oeme_standby_epoch"), 3.0);
    EXPECT_EQ(s.at("oeme_standby_disconnected"), 0.0);
    EXPECT_EQ(s.at("oeme_standby_frames_total"), static_cast<double>(standby.counters().frames));

    const auto fingerprint = [](const Exposition& out) {
        std::string found;
        for (const auto& [name, value] : out.samples) {
            if (name.starts_with("oeme_config_fingerprint_info{")) {
                found = name;
            }
        }
        return found;
    };
    EXPECT_FALSE(fingerprint(p).empty());
    EXPECT_EQ(fingerprint(s), fingerprint(p));

    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Metrics, AnAcknowledgementThatCameOnlyOnALaterLinkIsNotTimed) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 1});
    auto standby_core = make_standby_core(Shape{1, 1});
    auto first = std::make_unique<GateLink>(endpoint.connect());
    GateLink* first_view = first.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(first));
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    first_view->shut();
    const std::int64_t held = send_all(*primary, feed, trading_stream(11, 100, 50'000));
    wait_until(
        [&] { return standby.received() >= held && primary->stage_positions().durable >= held; });
    {
        const Exposition held_back{primary_metrics(*primary)};
        const double durable = held_back.at("oeme_sequence{stage=\"durable\"}");
        EXPECT_EQ(durable, static_cast<double>(held));
        EXPECT_EQ(held_back.at("oeme_replication_lag_commands"),
                  durable - held_back.at("oeme_replication_acked"));
        EXPECT_GT(held_back.at("oeme_replication_lag_commands"), 0.0);
        EXPECT_EQ(held_back.at("oeme_sequence{stage=\"replicated\"}"),
                  held_back.at("oeme_replication_acked"));
        EXPECT_LT(held_back.at("oeme_sequence{stage=\"results\"}"), durable);
    }
    std::this_thread::sleep_for(600ms);
    first_view->close();
    wait_until([&] { return standby.disconnected(); });
    standby.stop();
    standby.start(endpoint.connect());
    ASSERT_TRUE(primary->await(held));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(12, 1'000, 50'000))));

    const Exposition p{primary_metrics(*primary)};
    EXPECT_LT(p.at("oeme_replication_ack_max_seconds"), 0.5)
        << "a link's absence was timed as an acknowledgement";
    EXPECT_GT(p.at("oeme_replication_ack_seconds_count"), 0.0);
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(StandbyLost, OverTcpAStandbyThatReadsNothingDoesNotHoldThePrimaryInSend) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{2, 2},
                                PipelineConfig{}.replica_retained_bytes, 65'536, kDegrade, 3s);
    std::unique_ptr<ReplicationLink> frozen = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(frozen, nullptr);
    const std::vector<std::byte> hello = hello_bytes(-1);
    ASSERT_TRUE(frozen->send(hello));

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const std::int64_t last = send_all(*primary, feed, trading_stream(25, 400'000, 1'000));
    ASSERT_TRUE(primary->await(last))
        << "the primary waited in send for a standby that reads nothing";
    EXPECT_TRUE(primary->replicator()->degraded());
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(CatchUp, OverTcpAStandbyBeingBroughtUpDoesNotHoldTheAnswers) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{2, 2},
                                PipelineConfig{}.replica_retained_bytes, 65'536, kDegrade, 300ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(26, 200'000, 1'000))));
    ASSERT_TRUE(primary->replicator()->degraded());

    std::unique_ptr<ReplicationLink> slow = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(slow, nullptr);
    const std::vector<std::byte> hello = hello_bytes(-1);
    ASSERT_TRUE(slow->send(hello));
    wait_until([&] {
        return primary->replicator()->counters().resent
                   + primary->replicator()->counters().from_journal
               > 0;
    });
    std::this_thread::sleep_for(50ms);

    const auto began = std::chrono::steady_clock::now();
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(27, 1'000, 600'000))));
    EXPECT_LT(std::chrono::steady_clock::now() - began, 400ms)
        << "the answers waited for a send to the standby";
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

} // namespace
} // namespace oeme::core
