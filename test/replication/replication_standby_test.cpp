// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/replication/seed.hpp"
#include "oeme/core/replication/shipper.hpp"
#include "oeme/core/common/crc32.hpp"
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

TEST(StandbyLost, WaitingIsWaitingStill) {
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                     1'024, kWait, 50ms, &clock);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last = send_all(*primary, feed, setup_stream());
    clock.advance(1s);
    std::this_thread::sleep_for(50ms);
    EXPECT_LT(primary->stage_positions().results, last) << "answered with no standby";
    EXPECT_FALSE(primary->replicator()->degraded());
    primary->stop();
}

TEST(StandbyLost, WithNoStandbyThePrimaryGoesOnAfterTheTimeoutOnItsOwnDisk) {
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    // Ten minutes of the test's clock: nothing a run could wait out instead.
    auto primary =
        make_primary(primary_journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                     1'024, kDegrade, std::chrono::minutes{10}, &clock);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last = send_all(*primary, feed, setup_stream());
    clock.advance(std::chrono::minutes{9});
    std::this_thread::sleep_for(50ms);
    EXPECT_LT(primary->stage_positions().results, last) << "answered before the timeout";
    EXPECT_FALSE(primary->replicator()->degraded());
    clock.advance(std::chrono::minutes{1});
    wait_until([&] { return primary->stage_positions().results >= last; }, 5s);
    ASSERT_GE(primary->stage_positions().results, last) << "nothing answered without a standby";
    EXPECT_TRUE(primary->replicator()->degraded());
    EXPECT_EQ(primary->replicator()->counters().degradations, 1U);
    const auto at = primary->stage_positions();
    EXPECT_LE(at.results, at.durable) << "answered what the local disk does not hold";
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(StandbyLost, AStandbyThatStopsAcknowledgingIsLetGoAndTheAnswersGoOn) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    ManualClock clock;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{2, 2},
                     PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 200ms, &clock);
    std::atomic<std::int64_t> answered{0};
    primary->set_results_handler([&answered](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
            answered.fetch_add(1);
        }
    });
    auto standby_core = make_standby_core(Shape{2, 2});
    auto gate = std::make_unique<GateLink>(endpoint.connect());
    GateLink* gate_view = gate.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(gate));

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    EXPECT_FALSE(primary->replicator()->degraded());
    const std::int64_t before = answered.load();

    gate_view->shut();
    const std::int64_t last = send_all(*primary, feed, trading_stream(21, 200, 1'000));
    clock.advance(150ms);
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(answered.load(), before)
        << "answered before the standby acknowledged, within the timeout";
    run_clock_until(clock, [&] { return primary->replicator()->degraded(); }, 10ms);
    ASSERT_TRUE(primary->await(last)) << "the answers waited for a lost standby";
    EXPECT_TRUE(primary->replicator()->degraded());
    wait_until([&] { return standby.disconnected(); });
    EXPECT_TRUE(standby.disconnected()) << "the lost standby's link was not let go";

    standby.stop();
    auto second = std::make_unique<GateLink>(endpoint.connect());
    GateLink* second_view = second.get();
    standby.start(std::move(second));
    const std::int64_t more = send_all(*primary, feed, trading_stream(22, 200, 50'000));
    ASSERT_TRUE(primary->await(more));
    wait_until([&] { return !primary->replicator()->degraded(); });
    ASSERT_FALSE(primary->replicator()->degraded())
        << "a standby that came back was not waited for again";
    const std::int64_t answered_then = answered.load();
    second_view->shut();
    const std::int64_t held = send_all(*primary, feed, trading_stream(23, 50, 90'000));
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(answered.load(), answered_then) << "answered without the standby that came back";
    second_view->open();
    ASSERT_TRUE(primary->await(held));

    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
    EXPECT_EQ(primary->replicator()->counters().degradations, 1U);
    EXPECT_EQ(primary->replicator()->counters().connections, 2U);
}

TEST(StandbyLost, AStandbyThatAcknowledgesIsNeverLetGo) {
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                     1'024, kDegrade, 50ms, &clock);
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    for (std::uint64_t round = 0; round < 20; ++round) {
        const std::int64_t sent = send_all(
            *primary, feed,
            trading_stream(30 + round, 200, 1'000 + static_cast<std::int64_t>(round) * 1'000));
        clock.advance(30ms);
        ASSERT_TRUE(primary->await(sent));
    }
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    EXPECT_EQ(primary->replicator()->counters().degradations, 0U)
        << "a standby that kept up was let go";
}

TEST(StandbyLost, StoppingBeforeTheTimeoutWithNoStandbyDoesNotFail) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 60s);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last = send_all(*primary, feed, setup_stream());
    std::this_thread::sleep_for(20ms);
    EXPECT_LT(primary->stage_positions().results, last) << "answered before the timeout";
    const auto began = std::chrono::steady_clock::now();
    primary->stop();
    EXPECT_LT(std::chrono::steady_clock::now() - began, 30s) << "stop waited out the timeout";
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    EXPECT_GE(primary->stage_positions().results, last);
}

TEST(StandbyLost, WithoutAStandbyTheRetainedCopyKeepsTheNewestAndHoldsNothingUp) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 2}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(24, 40'000, 100'000))))
        << "the pipeline was held by a full retained copy";
    EXPECT_GT(primary->replicator()->counters().evicted, 0U);
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Replication, IsRefusedWithoutGroupCommitAndWithoutAnEndpoint) {
    EXPECT_THROW((PipelinedExchangeCore{{},
                                        {.ring_buffer_size = 1'024,
                                         .journaling_enabled = true,
                                         .group_commit = false,
                                         .replication = true}}),
                 std::invalid_argument);
    EXPECT_THROW((PipelinedExchangeCore{{}, {.ring_buffer_size = 1'024, .replication = true}}),
                 std::invalid_argument);
    PipelinedExchangeCore core{
        {}, {.ring_buffer_size = 1'024, .journaling_enabled = true, .replication = true}};
    EXPECT_THROW(core.start(), std::logic_error);
    PipelinedExchangeCore plain{{}, {.ring_buffer_size = 1'024}};
    MemoryEndpoint endpoint;
    EXPECT_THROW(plain.set_replication(endpoint), std::logic_error);
}

class ReplicationAck : public ::testing::TestWithParam<StandbyReplica::Ack> {};

INSTANTIATE_TEST_SUITE_P(Modes,
                         ReplicationAck,
                         ::testing::Values(StandbyReplica::Ack::RECEIVED,
                                           StandbyReplica::Ack::WRITTEN,
                                           StandbyReplica::Ack::DURABLE));

TEST_P(ReplicationAck, TheStandbysJournalRebuildsTheSameCore) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{2, 2});
    auto standby_core = make_standby_core(Shape{2, 2});
    MemorySnapshotStorage standby_journal;
    ASSERT_TRUE(standby_journal.start_journal(0));
    StandbyReplica standby{*standby_core, &standby_journal,
                           StandbyReplica::Config{.ack = GetParam()}};
    standby.start(endpoint.connect());

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(6, 2'000, 1'000))));
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();

    const std::optional<std::vector<std::byte>> journal = standby_journal.read_journal(0);
    ASSERT_TRUE(journal.has_value());
    auto rebuilt = make_standby_core(Shape{2, 2});
    ASSERT_TRUE(rebuilt->apply_journal_frame(*journal));
    rebuilt->settle_replay();

    const auto expected = primary->state_hash_stopped().hashes;
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, expected);
    EXPECT_EQ(rebuilt->state_hash_stopped().hashes, expected);
    EXPECT_EQ(journal, primary_journal.read_journal(0));
}

TEST_P(ReplicationAck, AStandbyBackHoldingAllThatWasSentHasItAnswered) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 1});
    auto standby_core = make_standby_core(Shape{1, 1});
    MemorySnapshotStorage standby_journal;
    ASSERT_TRUE(standby_journal.start_journal(0));
    auto first = std::make_unique<GateLink>(endpoint.connect());
    GateLink* first_view = first.get();
    StandbyReplica standby{*standby_core, &standby_journal,
                           StandbyReplica::Config{.ack = GetParam()}};
    standby.start(std::move(first));
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    first_view->shut();
    const std::int64_t held = send_all(*primary, feed, trading_stream(11, 100, 50'000));
    wait_until([&] { return standby.written() >= held; });
    ASSERT_GE(standby.written(), held);
    std::this_thread::sleep_for(20ms);
    first_view->close();
    wait_until([&] { return standby.disconnected(); });
    standby.stop();
    standby.start(endpoint.connect());

    wait_until([&] { return primary->stage_positions().results >= held; }, 5s);
    EXPECT_GE(primary->stage_positions().results, held) << "answered only once more came";

    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(12, 100, 50'000))));
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    EXPECT_FALSE(standby.failed()) << standby.failure();
}

TEST(Replication, ASnapshotOnThePrimaryDoesNotDisturbTheStandby) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{2, 2});
    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(8, 1'500, 1'000))));
    ASSERT_EQ(primary->snapshot(1, 1'700'000'100'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(9, 1'500, 100'000))));
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value());
    EXPECT_TRUE(*agreed);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

TEST(Replication, AFullRetainedCopyHoldsThePipelineBackAndLosesNothing) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2}, 384 * 1024, 65'536);
    auto standby_core = make_standby_core(Shape{1, 2});
    auto gate = std::make_unique<GateLink>(endpoint.connect());
    GateLink* gate_view = gate.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(gate));

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    gate_view->shut();
    const std::int64_t last = send_all(*primary, feed, trading_stream(10, 30'000, 1'000));
    wait_until([&] { return primary->replicator()->counters().stalls > 0 || primary->failed(); });
    EXPECT_GT(primary->replicator()->counters().stalls, 0U) << "the retained copy was never full";
    EXPECT_LT(primary->stage_positions().results, last);
    gate_view->open();
    ASSERT_TRUE(primary->await(last)) << primary->failure().what;
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

std::array<std::byte, kReplicationHeaderBytes> damaged_hello() {
    std::array<std::byte, kReplicationHeaderBytes> bytes{};
    encode_replication_header(
        ReplicationHeader{
            .type = ReplicationMessage::HELLO, .sequence = -1, .epoch = 0, .payload = 0},
        bytes.data());
    bytes[8] ^= std::byte{0x40};
    return bytes;
}

std::vector<std::byte> one_user_frame(std::int64_t uid, std::int64_t sequence) {
    JournalWriter writer;
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = uid;
    writer.append(add, sequence);
    const std::span<const std::byte> block = writer.take_block();
    return {block.begin(), block.end()};
}

TEST(StandbyReplica, SaysWhereItIsAndAcknowledgesWhatItReceives) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    StandbyReplica standby{*core, nullptr, StandbyReplica::Config{}, 41};
    standby.start(std::move(standby_end));

    const std::optional<ReplicationHeader> hello = primary.next();
    ASSERT_TRUE(hello.has_value());
    EXPECT_EQ(hello->type, ReplicationMessage::HELLO);
    EXPECT_EQ(hello->sequence, 41);

    primary.send(ReplicationMessage::FRAME, 42, one_user_frame(500, 42));
    primary.send(ReplicationMessage::FRAME, 45, {});
    std::int64_t acknowledged = -1;
    while (acknowledged < 45) {
        const std::optional<ReplicationHeader> ack = primary.next();
        ASSERT_TRUE(ack.has_value()) << "no acknowledgement of 45";
        ASSERT_EQ(ack->type, ReplicationMessage::ACK);
        EXPECT_GT(ack->sequence, acknowledged);
        acknowledged = ack->sequence;
    }
    wait_until([&] { return standby.applied() == 45; });
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
    EXPECT_NE(core->profile(500), nullptr) << "the frame was not applied";
}

class HeldJournal final : public SnapshotStorage {
public:
    void release() {
        {
            const std::lock_guard lock{mutex_};
            held_ = false;
        }
        released_.notify_all();
    }
    [[nodiscard]] bool syncing() const noexcept { return syncing_.load(); }

    [[nodiscard]] bool store(std::int64_t snapshot_id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        return inner_.store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return inner_.load(snapshot_id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t snapshot_id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return inner_.exists(snapshot_id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t snapshot_id) override {
        return inner_.start_journal(snapshot_id);
    }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return inner_.append_journal(block);
    }
    [[nodiscard]] bool append_journal_unsynced(std::span<const std::byte> block) override {
        return inner_.append_journal_unsynced(block);
    }
    [[nodiscard]] bool sync_journal() override {
        std::unique_lock lock{mutex_};
        syncing_.store(true);
        released_.wait(lock, [this] { return !held_; });
        syncing_.store(false);
        return inner_.sync_journal();
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) override {
        return inner_.read_journal(snapshot_id);
    }
    [[nodiscard]] bool discard_journal(std::int64_t snapshot_id) override {
        return inner_.discard_journal(snapshot_id);
    }

private:
    MemorySnapshotStorage inner_;
    std::mutex mutex_;
    std::condition_variable released_;
    bool held_ = true;
    std::atomic<bool> syncing_{false};
};

class FailingJournal final : public SnapshotStorage {
public:
    enum class Fail { APPEND, SYNC, STORE, NOTHING };
    explicit FailingJournal(Fail what,
                            std::chrono::milliseconds append_takes = {},
                            std::chrono::milliseconds sync_takes = {})
        : what_{what}, append_takes_{append_takes}, sync_takes_{sync_takes} {}

    [[nodiscard]] bool store(std::int64_t snapshot_id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        return what_ != Fail::STORE
               && inner_.store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return inner_.load(snapshot_id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t snapshot_id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return inner_.exists(snapshot_id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t snapshot_id) override {
        return inner_.start_journal(snapshot_id);
    }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return what_ != Fail::APPEND && inner_.append_journal(block);
    }
    [[nodiscard]] bool append_journal_unsynced(std::span<const std::byte> block) override {
        std::this_thread::sleep_for(append_takes_);
        return what_ != Fail::APPEND && inner_.append_journal_unsynced(block);
    }
    [[nodiscard]] bool sync_journal() override {
        std::this_thread::sleep_for(sync_takes_);
        return what_ != Fail::SYNC && inner_.sync_journal();
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) override {
        return inner_.read_journal(snapshot_id);
    }
    [[nodiscard]] bool discard_journal(std::int64_t snapshot_id) override {
        return inner_.discard_journal(snapshot_id);
    }

private:
    Fail what_;
    std::chrono::milliseconds append_takes_;
    std::chrono::milliseconds sync_takes_;
    MemorySnapshotStorage inner_;
};

TEST(StandbyReplica, AJournalThatCannotBeWrittenOrSyncedFailsIt) {
    for (const auto& [what, expected] :
         {std::pair{FailingJournal::Fail::APPEND, "could not be written"},
          std::pair{FailingJournal::Fail::SYNC, "could not be synced"}}) {
        auto [primary_end, standby_end] = memory_link_pair();
        FakePrimary primary{std::move(primary_end)};
        auto core = make_standby_core(Shape{});
        FailingJournal journal{what};
        ASSERT_TRUE(journal.start_journal(0));
        StandbyReplica standby{*core, &journal,
                               StandbyReplica::Config{.ack = StandbyReplica::Ack::DURABLE}};
        standby.start(std::move(standby_end));
        ASSERT_TRUE(primary.next().has_value());

        primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
        wait_until([&] { return standby.failed(); });
        ASSERT_TRUE(standby.failed()) << expected;
        EXPECT_NE(standby.failure().find(expected), std::string::npos) << standby.failure();
        if (what == FailingJournal::Fail::APPEND) {
            EXPECT_LT(standby.written(), 0) << "a frame the journal refused was counted as written";
        }
        standby.stop();
    }
}

TEST(StandbyReplica, ASlowSyncDoesNotHoldBackTheFramesQueuedBehindIt) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    FailingJournal journal{FailingJournal::Fail::NOTHING, 1ms, 10ms};
    ASSERT_TRUE(journal.start_journal(0));
    StandbyReplica standby{*core, &journal,
                           StandbyReplica::Config{.ack = StandbyReplica::Ack::WRITTEN}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());

    constexpr std::int64_t kFrames = 200;
    const auto began = std::chrono::steady_clock::now();
    for (std::int64_t i = 0; i < kFrames; ++i) {
        primary.send(ReplicationMessage::FRAME, i, one_user_frame(500 + i, i));
    }
    wait_until([&] { return standby.written() >= kFrames - 1; }, 20s);
    const auto took = std::chrono::steady_clock::now() - began;
    ASSERT_GE(standby.written(), kFrames - 1);
    // A sync a frame is 2.2 s; the writes alone, then a sync, 0.21 s.
    EXPECT_LT(took, 1s) << "frames written a sync at a time";
    std::int64_t acknowledged = -1;
    while (acknowledged < kFrames - 1) {
        const std::optional<ReplicationHeader> ack = primary.next();
        ASSERT_TRUE(ack.has_value()) << "no acknowledgement of the last frame";
        ASSERT_EQ(ack->type, ReplicationMessage::ACK);
        EXPECT_GT(ack->sequence, acknowledged);
        acknowledged = ack->sequence;
    }
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
}

TEST(StandbyReplica, ASnapshotThatCannotBeWrittenFailsIt) {
    // The primary's loss timeout is on the test's clock too, and outlasts the hour it is moved.
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 1},
                     PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 2h, &clock);
    auto standby_core = make_standby_core(Shape{1, 1});
    FailingJournal journal{FailingJournal::Fail::STORE};
    ASSERT_TRUE(journal.start_journal(0));
    StandbyReplica standby{
        *standby_core, &journal,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}};
    standby.start(endpoint.connect());
    primary->start();
    // Taken on before the clock moves: the greeting's deadline is on it too.
    wait_until([&] { return primary->replica_connected(); });
    ASSERT_TRUE(primary->replica_connected());
    testing::PipelinedFeed feed{*primary};
    const std::int64_t setup = send_all(*primary, feed, setup_stream());
    ASSERT_TRUE(primary->await(setup));
    wait_until([&] { return standby.applied() >= setup; });
    clock.advance(1h);
    for (int round = 0; round < 50 && !standby.failed(); ++round) {
        static_cast<void>(send_all(
            *primary, feed,
            trading_stream(static_cast<std::uint64_t>(5 + round), 100, 1'000 + 10'000 * round)));
        wait_until([&] { return standby.failed(); }, 200ms);
    }
    ASSERT_TRUE(standby.failed());
    EXPECT_NE(standby.failure().find("snapshot could not be written"), std::string::npos)
        << standby.failure();
    EXPECT_EQ(standby.counters().snapshots, 0U);
    clock.advance(3h);
    primary->stop();
    standby.stop();
}

TEST(StandbyReplica, ADamagedMessageHeaderFailsIt) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    StandbyReplica standby{*core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());
    primary.send_raw(damaged_hello());
    wait_until([&] { return standby.failed(); });
    ASSERT_TRUE(standby.failed());
    EXPECT_NE(standby.failure().find("damaged message header"), std::string::npos)
        << standby.failure();
    standby.stop();
}

std::optional<ReplicationHeader> probe_result(FakePrimary& primary) {
    std::optional<ReplicationHeader> answer;
    while ((answer = primary.next()).has_value()
           && answer->type != ReplicationMessage::PROBE_RESULT) {
    }
    return answer;
}

TEST(StandbyReplica, AProbeOfASequenceNeverMarkedIsAnsweredWithoutHashesAndCountedSkipped) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    StandbyReplica standby{*core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());
    primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
    const std::array<std::byte, 3> nonsense{std::byte{1}, std::byte{2}, std::byte{3}};
    primary.send(ReplicationMessage::PROBE, 0, nonsense);
    const std::optional<ReplicationHeader> answer = probe_result(primary);
    ASSERT_TRUE(answer.has_value()) << "the probe was not answered";
    EXPECT_EQ(answer->sequence, 0);
    EXPECT_EQ(answer->payload, 0U) << "nothing to compare with: no hashes";
    EXPECT_EQ(standby.counters().probes_skipped, 1U);
    EXPECT_EQ(standby.counters().probes_mismatched, 0U);
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
}

TEST(StandbyReplica, AMarkReachedIsTakenAndAProbeItCannotReadMatchesNothing) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    StandbyReplica standby{*core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());
    primary.send(ReplicationMessage::MARK, 1, {});
    primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
    primary.send(ReplicationMessage::REACHED, 1, {});
    const std::array<std::byte, 3> nonsense{std::byte{1}, std::byte{2}, std::byte{3}};
    primary.send(ReplicationMessage::PROBE, 1, nonsense);
    const std::optional<ReplicationHeader> answer = probe_result(primary);
    ASSERT_TRUE(answer.has_value()) << "the probe was not answered";
    EXPECT_EQ(answer->sequence, 1);
    EXPECT_GT(answer->payload, 0U) << "the answer has the standby's hashes";
    EXPECT_EQ(standby.counters().probes_mismatched, 1U);
    EXPECT_EQ(standby.counters().probes_skipped, 0U);
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
}

std::optional<ReplicationHeader> next_said(FakeStandby& peer) {
    std::optional<ReplicationHeader> got = peer.next();
    while (got.has_value() && got->type == ReplicationMessage::HEARTBEAT) {
        got = peer.next();
    }
    return got;
}

TEST(NextRun, AStandbyOfAnEarlierRunIsToldWhatThisRunBeganFromOrToBeSeeded) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 50ms);
    primary->set_epoch(3);
    primary->start();
    FakeStandby stranger{endpoint.connect()};
    stranger.send(ReplicationMessage::HELLO, 7, test_hello(), 2);
    const std::optional<ReplicationHeader> told = next_said(stranger);
    ASSERT_TRUE(told.has_value());
    EXPECT_EQ(told->type, ReplicationMessage::NEEDS_SEED) << "this run began from nothing it knows";
    EXPECT_EQ(told->epoch, 3U);
    primary->stop();
    EXPECT_EQ(primary->replicator()->counters().seeds_needed, 1U);

    MemoryEndpoint endpoint2;
    MemorySnapshotStorage journal2;
    auto next = make_primary(journal2, endpoint2, Shape{}, PipelineConfig{}.replica_retained_bytes,
                             1'024, kDegrade, 50ms);
    next->set_epoch(3);
    next->set_previous_run(2, -1);
    next->start();
    FakeStandby follower{endpoint2.connect()};
    follower.send(ReplicationMessage::HELLO, 7, test_hello(), 2);
    const std::optional<ReplicationHeader> began = next_said(follower);
    ASSERT_TRUE(began.has_value());
    EXPECT_EQ(began->type, ReplicationMessage::NEXT_RUN);
    EXPECT_EQ(began->epoch, 3U);
    EXPECT_EQ(began->sequence, -1);
    ASSERT_GE(follower.payload().size(), kNextRunHeadBytes);
    EXPECT_EQ(follower.payload()[0], std::byte{2}) << "the run it began from";
    FakeStandby older{endpoint2.connect()};
    older.send(ReplicationMessage::HELLO, 7, test_hello(), 1);
    const std::optional<ReplicationHeader> refused = next_said(older);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->type, ReplicationMessage::NEEDS_SEED)
        << "a run before the one it began from";
    next->stop();
    EXPECT_EQ(next->replicator()->counters().next_runs, 1U);
}

TEST(NextRun, AStandbyBeginsTheNextRunOnlyFromTheStateItBeganFrom) {
    for (const bool same : {true, false}) {
        MemoryEndpoint endpoint;
        MemorySnapshotStorage journal;
        auto primary = make_primary(journal, endpoint, Shape{},
                                    PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
        primary->set_epoch(2);
        primary->set_previous_run(1, -1);
        auto standby_core = make_standby_core(Shape{});
        std::int64_t held = -1;
        if (!same) {
            ASSERT_TRUE(standby_core->apply_journal_frame(one_user_frame(77, 0)));
            held = 0;
        }
        StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.epoch = 1}, held};
        primary->start();
        standby.start(endpoint.connect());
        for (int i = 0; i < 500 && !standby.disconnected(); ++i) {
            std::this_thread::sleep_for(10ms);
        }
        standby.stop();
        EXPECT_FALSE(standby.failed()) << standby.failure();
        if (same) {
            EXPECT_EQ(standby.turn(), StandbyReplica::Turn::NEXT_RUN);
            EXPECT_EQ(standby.next_epoch(), 2U);
        } else {
            EXPECT_EQ(standby.turn(), StandbyReplica::Turn::SEED);
            EXPECT_NE(standby.turn_reason().find("another point"), std::string::npos)
                << standby.turn_reason();
        }
        primary->stop();
    }
}

class SendsNoMoreThan final : public ReplicationLink {
public:
    SendsNoMoreThan(std::unique_ptr<ReplicationLink> inner, int sends)
        : inner_{std::move(inner)}, left_{sends} {}

    bool send(std::span<const std::byte> bytes) override {
        if (left_.fetch_sub(1) <= 0) {
            return false;
        }
        return inner_->send(bytes);
    }
    std::ptrdiff_t receive(std::span<std::byte> into) override { return inner_->receive(into); }
    void close() noexcept override { inner_->close(); }

private:
    std::unique_ptr<ReplicationLink> inner_;
    std::atomic<int> left_;
};

// Without a key the greeting is two sends; every send after them fails here.
TEST(NextRun, AStandbyWhoseFirstAcknowledgementCannotBeSentStillHearsTheAnswerToItsGreeting) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    ASSERT_TRUE(core->apply_journal_frame(one_user_frame(77, 0)));
    StandbyReplica standby{*core, nullptr, StandbyReplica::Config{.epoch = 1}, 0};
    standby.start(std::make_unique<SendsNoMoreThan>(std::move(standby_end), 2));
    const std::optional<ReplicationHeader> hello = primary.next();
    ASSERT_TRUE(hello.has_value());
    EXPECT_EQ(hello->type, ReplicationMessage::HELLO);
    EXPECT_EQ(hello->sequence, 0);
    std::array<std::byte, 8> began{};
    began[0] = std::byte{1};
    primary.send(ReplicationMessage::NEXT_RUN, -1, began, 2);
    primary.close();
    wait_until([&] { return standby.disconnected(); });
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
    EXPECT_EQ(standby.turn(), StandbyReplica::Turn::SEED)
        << "the answer to the greeting was lost with the acknowledgement";
    EXPECT_NE(standby.turn_reason().find("another point"), std::string::npos)
        << standby.turn_reason();
}

TEST(Seed, EveryBodyOfTheSnapshotArrivesWholeAndTheDescriptorLast) {
    MemorySnapshotStorage from;
    std::vector<std::byte> big(kSeedPieceData * 2 + 123);
    for (std::size_t i = 0; i < big.size(); ++i) {
        big[i] = static_cast<std::byte>(i * 7);
    }
    const std::vector<std::byte> small{std::byte{1}, std::byte{2}, std::byte{3}};
    ASSERT_TRUE(from.store(4, 90, 1'000, SnapshotModule::RISK_ENGINE, 0, big));
    ASSERT_TRUE(from.store(4, 90, 1'000, SnapshotModule::MATCHING_ENGINE, 1, small));
    ASSERT_TRUE(from.store(4, 90, 1'000, SnapshotModule::SESSIONS, 0, {}));
    ASSERT_TRUE(from.store(4, 90, 1'000, SnapshotModule::DESCRIPTOR, 0, small));
    auto [primary_end, standby_end] = memory_link_pair();
    SeedSent sent;
    std::thread sender{[&] {
        MessageSeal none;
        sent = send_seed(*primary_end, none, from,
                         SeedSnapshot{.id = 4, .sequence = 90, .timestamp = 1'000}, 5);
    }};
    MemorySnapshotStorage into;
    MessageAssembler incoming;
    MessageSeal none;
    const SeedTaken taken = take_seed(*standby_end, incoming, none, into, 5s);
    sender.join();
    ASSERT_TRUE(taken.ok) << taken.why;
    EXPECT_TRUE(sent.ok);
    EXPECT_EQ(sent.bodies, 4U);
    EXPECT_EQ(taken.bodies, 4U);
    EXPECT_EQ(taken.epoch, 5U);
    EXPECT_EQ(taken.snapshot.id, 4);
    EXPECT_EQ(taken.snapshot.sequence, 90);
    EXPECT_EQ(into.load(4, SnapshotModule::RISK_ENGINE, 0), big);
    EXPECT_EQ(into.load(4, SnapshotModule::MATCHING_ENGINE, 1), small);
    EXPECT_EQ(into.load(4, SnapshotModule::SESSIONS, 0), std::vector<std::byte>{});
    EXPECT_EQ(into.load(4, SnapshotModule::DESCRIPTOR, 0), small);
}

TEST(Seed, APieceThatDoesNotHoldOrAnEndThatDoesNotMatchIsRefused) {
    const auto piece = [](std::uint32_t crc, std::uint64_t offset,
                          std::span<const std::byte> data) {
        std::vector<std::byte> out(kSeedPieceBytes + data.size());
        encode_seed_piece(SeedPiece{.module = 0,
                                    .instance = 0,
                                    .offset = offset,
                                    .total = 3,
                                    .crc = crc,
                                    .sequence = 9,
                                    .timestamp = 1},
                          out.data());
        std::ranges::copy(data, out.begin() + kSeedPieceBytes);
        return out;
    };
    const std::array<std::byte, 3> body{std::byte{1}, std::byte{2}, std::byte{3}};
    for (const int damage : {0, 1, 2}) {
        auto [primary_end, standby_end] = memory_link_pair();
        FakePrimary primary{std::move(primary_end)};
        if (damage == 0) {
            primary.send(ReplicationMessage::SEED, 4, piece(12345, 0, body), 1);
        } else if (damage == 1) {
            primary.send(ReplicationMessage::SEED, 4, piece(crc32(body), 1, body), 1);
        } else {
            primary.send(ReplicationMessage::SEED, 4, piece(crc32(body), 0, body), 1);
            std::array<std::byte, kSeedEndBytes> end{};
            end[0] = std::byte{4};
            end[8] = std::byte{2};
            primary.send(ReplicationMessage::SEED_END, 9, end, 1);
        }
        MemorySnapshotStorage into;
        MessageAssembler incoming;
        MessageSeal none;
        const SeedTaken taken = take_seed(*standby_end, incoming, none, into, 2s);
        EXPECT_FALSE(taken.ok) << damage;
        EXPECT_FALSE(taken.why.empty());
    }
}

TEST(Seed, ABodysStatedSizeIsNotTakenOnTrustAndAPiecePastItIsRefused) {
    const std::array<std::byte, 3> data{std::byte{1}, std::byte{2}, std::byte{3}};
    const auto piece = [&data](std::uint64_t total) {
        std::vector<std::byte> out(kSeedPieceBytes + data.size());
        encode_seed_piece(SeedPiece{.module = 0,
                                    .instance = 0,
                                    .offset = 0,
                                    .total = total,
                                    .crc = crc32(data),
                                    .sequence = 9,
                                    .timestamp = 1},
                          out.data());
        std::ranges::copy(data, out.begin() + kSeedPieceBytes);
        return out;
    };
    {
        auto [primary_end, standby_end] = memory_link_pair();
        FakePrimary primary{std::move(primary_end)};
        primary.send(ReplicationMessage::SEED, 4, piece(std::uint64_t{1} << 62), 1);
        primary.close();
        MemorySnapshotStorage into;
        MessageAssembler incoming;
        MessageSeal none;
        SeedTaken taken;
        EXPECT_NO_THROW(taken = take_seed(*standby_end, incoming, none, into, 2s));
        EXPECT_FALSE(taken.ok);
        EXPECT_EQ(taken.why, "the seed's link was lost") << taken.why;
        EXPECT_EQ(taken.bodies, 0U);
    }
    {
        auto [primary_end, standby_end] = memory_link_pair();
        FakePrimary primary{std::move(primary_end)};
        primary.send(ReplicationMessage::SEED, 4, piece(2), 1);
        MemorySnapshotStorage into;
        MessageAssembler incoming;
        MessageSeal none;
        const SeedTaken taken = take_seed(*standby_end, incoming, none, into, 2s);
        EXPECT_FALSE(taken.ok);
        EXPECT_EQ(taken.why, "a seed piece that does not hold") << taken.why;
        EXPECT_FALSE(into.exists(4, SnapshotModule::RISK_ENGINE, 0))
            << "a body past its size stored";
    }
}

class StandbyJournal : public ::testing::TestWithParam<StandbyReplica::Ack> {};

INSTANTIATE_TEST_SUITE_P(Modes,
                         StandbyJournal,
                         ::testing::Values(StandbyReplica::Ack::RECEIVED,
                                           StandbyReplica::Ack::WRITTEN,
                                           StandbyReplica::Ack::DURABLE));

TEST_P(StandbyJournal, ADiskThatDoesNotSyncDoesNotHoldTheApplierBack) {
    // WRITTEN's writes wait behind the held sync on the journal's one thread.
    const StandbyReplica::Ack mode = GetParam();
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    HeldJournal journal;
    ASSERT_TRUE(journal.start_journal(0));
    StandbyReplica standby{*core, &journal, StandbyReplica::Config{.ack = mode}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());

    primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
    wait_until([&] { return journal.syncing(); });
    primary.send(ReplicationMessage::FRAME, 1, one_user_frame(501, 1));
    primary.send(ReplicationMessage::FRAME, 4, {});
    wait_until([&] { return standby.applied() == 4; });
    EXPECT_EQ(standby.applied(), 4) << "the applier waited for the disk";
    EXPECT_NE(core->profile(501), nullptr);
    {
        const Exposition held{standby_metrics(standby)};
        EXPECT_FALSE(held.samples.contains("oeme_books{shard=\"0\"}"))
            << "the books, read while the applier changes them";
        EXPECT_GT(held.at("process_resident_memory_bytes"), 0.0);
        EXPECT_EQ(held.at("oeme_standby_sequence{stage=\"received\"}"), 4.0);
        EXPECT_EQ(held.at("oeme_standby_sequence{stage=\"applied\"}"), 4.0);
        EXPECT_LT(held.at("oeme_standby_sequence{stage=\"written\"}"), 4.0);
    }

    std::int64_t acknowledged = -1;
    if (mode == StandbyReplica::Ack::DURABLE) {
        const std::optional<ReplicationHeader> early = primary.next(200ms);
        EXPECT_FALSE(early.has_value())
            << "acknowledged " << early->sequence << " before it was synced";
    } else if (mode == StandbyReplica::Ack::RECEIVED) {
        while (acknowledged < 4) {
            const std::optional<ReplicationHeader> ack = primary.next();
            ASSERT_TRUE(ack.has_value()) << "no acknowledgement of 4 while the disk was held";
            acknowledged = ack->sequence;
        }
    }

    journal.release();
    if (mode == StandbyReplica::Ack::DURABLE) {
        const std::optional<ReplicationHeader> first = primary.next();
        ASSERT_TRUE(first.has_value()) << "no acknowledgement once the disk answered";
        EXPECT_EQ(first->sequence, 0) << "acknowledged as durable what was not yet written";
        acknowledged = first->sequence;
    }
    while (acknowledged < 4) {
        const std::optional<ReplicationHeader> ack = primary.next();
        ASSERT_TRUE(ack.has_value()) << "no acknowledgement of 4 once the disk answered";
        acknowledged = ack->sequence;
    }
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
    const std::optional<std::vector<std::byte>> kept = journal.read_journal(0);
    ASSERT_TRUE(kept.has_value());
    auto rebuilt = make_standby_core(Shape{});
    ASSERT_TRUE(rebuilt->apply_journal_frame(*kept));
    EXPECT_NE(rebuilt->profile(501), nullptr) << "the journal lost a frame";
}

TEST(StandbyJournal, AFullQueueStopsTheReceiverUntilThereIsRoom) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    HeldJournal journal;
    ASSERT_TRUE(journal.start_journal(0));
    const std::size_t frame = one_user_frame(500, 0).size();
    StandbyReplica standby{*core, &journal, StandbyReplica::Config{.queue_bytes = 3 * frame}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());

    primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
    wait_until([&] { return journal.syncing(); });
    for (std::int64_t i = 1; i < 20; ++i) {
        primary.send(ReplicationMessage::FRAME, i, one_user_frame(500 + i, i));
    }
    wait_until([&] { return standby.counters().held_back != 0; });
    std::this_thread::sleep_for(50ms);
    EXPECT_GE(standby.counters().held_back, 1U) << "the receiver never waited for room";
    EXPECT_LE(standby.counters().unwritten, 3U) << "the journal's queue went past its bound";
    EXPECT_LT(standby.received(), 19) << "everything was taken in while the disk was held";

    journal.release();
    wait_until([&] { return standby.written() == 19 && standby.applied() == 19; });
    wait_until([&] {
        const StandbyReplica::Counters c = standby.counters();
        return c.unwritten == 0 && c.queued == 0;
    });
    EXPECT_EQ(standby.counters().unwritten_bytes, 0U)
        << "the journal's queue did not give back its room";
    EXPECT_EQ(standby.counters().queued_bytes, 0U)
        << "the applier's queue did not give back its room";
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
    EXPECT_EQ(standby.received(), 19);
    const std::optional<std::vector<std::byte>> kept = journal.read_journal(0);
    ASSERT_TRUE(kept.has_value());
    auto rebuilt = make_standby_core(Shape{});
    ASSERT_TRUE(rebuilt->apply_journal_frame(*kept));
    for (std::int64_t i = 0; i < 20; ++i) {
        EXPECT_NE(rebuilt->profile(500 + i), nullptr) << "the journal lost frame " << i;
    }
}

TEST(StandbyJournal, AFrameLargerThanTheBoundStillComesIn) {
    auto [primary_end, standby_end] = memory_link_pair();
    FakePrimary primary{std::move(primary_end)};
    auto core = make_standby_core(Shape{});
    MemorySnapshotStorage journal;
    ASSERT_TRUE(journal.start_journal(0));
    StandbyReplica standby{*core, &journal, StandbyReplica::Config{.queue_bytes = 1}};
    standby.start(std::move(standby_end));
    ASSERT_TRUE(primary.next().has_value());
    for (std::int64_t i = 0; i < 10; ++i) {
        primary.send(ReplicationMessage::FRAME, i, one_user_frame(700 + i, i));
    }
    wait_until([&] { return standby.written() == 9 && standby.applied() == 9; });
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
    EXPECT_EQ(standby.written(), 9) << "a frame larger than the bound never came in";
}

TEST(StandbyReplica, RefusesADamagedFrameOneThatDoesNotFollowAndOneOfAnotherEpoch) {
    enum class Case { DAMAGED, REPEATED, EPOCH };
    for (const Case what : {Case::DAMAGED, Case::REPEATED, Case::EPOCH}) {
        auto [primary_end, standby_end] = memory_link_pair();
        FakePrimary primary{std::move(primary_end)};
        auto core = make_standby_core(Shape{});
        StandbyReplica standby{*core, nullptr,
                               StandbyReplica::Config{.epoch = what == Case::EPOCH ? 1U : 0U}};
        standby.start(std::move(standby_end));
        ASSERT_TRUE(primary.next().has_value());

        if (what != Case::EPOCH) {
            primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
        }
        if (what == Case::DAMAGED) {
            std::vector<std::byte> frame = one_user_frame(501, 1);
            frame.back() ^= std::byte{0x40};
            primary.send(ReplicationMessage::FRAME, 1, frame);
        } else {
            primary.send(ReplicationMessage::FRAME, 0, one_user_frame(501, 0));
        }
        wait_until([&] { return standby.failed(); });
        ASSERT_TRUE(standby.failed());
        const char* expected = what == Case::DAMAGED    ? "checksums"
                               : what == Case::REPEATED ? "does not follow"
                                                        : "another epoch";
        EXPECT_NE(standby.failure().find(expected), std::string::npos) << standby.failure();
        standby.stop();
        EXPECT_EQ(core->profile(501), nullptr) << "a refused frame was applied";
    }
}

TEST(Replication, AStandbyThatHoldsLessThanWasLetGoIsSentTheJournal) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{});
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    standby.stop();

    FakeStandby stranger{endpoint.connect()};
    stranger.send(ReplicationMessage::HELLO, -1, test_hello());
    std::optional<ReplicationHeader> first = stranger.next();
    while (first.has_value() && first->type == ReplicationMessage::HEARTBEAT) {
        first = stranger.next();
    }
    ASSERT_TRUE(first.has_value()) << "a standby that holds too little was sent nothing";
    EXPECT_EQ(first->type, ReplicationMessage::FRAME);
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    stranger.close();

    standby.start(endpoint.connect());
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(12, 200, 1'000))));
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

TEST(Replication, AnAcknowledgementOfWhatWasNeverSentDropsTheLinkNotThePrimary) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
    primary->start();
    FakeStandby liar{endpoint.connect()};
    liar.send(ReplicationMessage::HELLO, -1, test_hello());
    wait_until([&] { return primary->replica_connected(); });
    ASSERT_TRUE(primary->replica_connected());
    liar.send(ReplicationMessage::ACK, 1'000'000, {});
    // The count goes up just before the link is dropped: wait for both.
    wait_until([&] {
        return primary->replicator()->counters().broken > 0 && !primary->replica_connected();
    });
    EXPECT_EQ(primary->replicator()->counters().broken, 1U);
    EXPECT_FALSE(primary->replica_connected());
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    testing::PipelinedFeed feed{*primary};
    EXPECT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Replication, ARetainPastWhatTheStandbyHoldsDropsTheLinkAndKeepsTheJournal) {
    oeme::test::TempFolder folder{"retain_past"};
    MemoryEndpoint endpoint;
    FileSnapshotStorage journal{folder.path(), "primary"};
    journal.set_max_journal_file_size(8 * 1024);
    auto primary = make_primary(journal, endpoint, Shape{1, 1},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const std::int64_t end = send_all(*primary, feed, trading_stream(83, 3'000, 1'000));
    ASSERT_TRUE(primary->await(end));
    const std::size_t partitions = journal.journal_partitions(0).size();
    ASSERT_GE(partitions, 3U);

    std::unique_ptr<ReplicationLink> link = endpoint.connect();
    const std::vector<std::byte> bytes = hello_bytes_then(-1, ReplicationMessage::RETAIN, end);
    ASSERT_TRUE(link->send(bytes));
    wait_until([&] { return primary->replicator()->counters().broken > 0; });
    EXPECT_EQ(primary->replicator()->counters().broken, 1U);
    EXPECT_EQ(primary->replicator()->counters().partitions_dropped, 0U);
    EXPECT_EQ(journal.journal_partitions(0).size(), partitions);
    link->close();
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Replication, ARetainThatOvertakesItsAcknowledgementKeepsTheLink) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 1s);
    primary->start();
    FakeStandby standby{endpoint.connect()};
    standby.send(ReplicationMessage::HELLO, -1, test_hello());
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last = send_all(*primary, feed, setup_stream());
    std::int64_t received = -1;
    while (received < last) {
        const std::optional<ReplicationHeader> got = standby.next();
        ASSERT_TRUE(got.has_value()) << "the frames stopped at " << received;
        if (got->type == ReplicationMessage::FRAME) {
            received = got->sequence;
        }
    }
    // The standby's snapshot thread speaks before its receiving thread acknowledges.
    standby.send(ReplicationMessage::RETAIN, received, {});
    standby.send(ReplicationMessage::ACK, received, {});
    ASSERT_TRUE(primary->await(last));
    const Replicator::Counters counters = primary->replicator()->counters();
    EXPECT_EQ(counters.broken, 0U);
    EXPECT_EQ(counters.degradations, 0U);
    EXPECT_EQ(counters.connections, 1U);
    standby.close();
    primary->stop();
}

TEST(Replication, AGreetingThatIsNotAHelloIsDamagedOrNeverComesIsRefused) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
    primary->start();
    const auto refused = [&] { return primary->replicator()->counters().refused; };

    FakeStandby acker{endpoint.connect()};
    acker.send(ReplicationMessage::ACK, -1, test_hello());
    wait_until([&] { return refused() >= 1; });
    EXPECT_EQ(refused(), 1U) << "an ACK was taken for a greeting";

    std::unique_ptr<ReplicationLink> damaged = endpoint.connect();
    ASSERT_TRUE(damaged->send(damaged_hello()));
    wait_until([&] { return refused() >= 2; });
    EXPECT_EQ(refused(), 2U) << "a damaged greeting was taken";

    std::unique_ptr<ReplicationLink> gone = endpoint.connect();
    gone->close();
    wait_until([&] { return refused() >= 3; });
    EXPECT_EQ(refused(), 3U) << "a peer gone before its greeting was waited for";

    EXPECT_FALSE(primary->replica_connected());
    EXPECT_EQ(primary->replicator()->counters().broken, 0U);
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Replication, AStandbyUnderOtherRulesIsRefused) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
    primary->start();
    const auto refused = [&] { return primary->replicator()->counters().refused; };

    ExchangeCoreConfig other;
    other.matching.self_trade_prevention = SelfTradePrevention::CANCEL_BOTH;
    auto standby_core = std::make_unique<PipelinedExchangeCore>(
        other, PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 1, .risk_shards = 1});
    add_symbols(*standby_core);
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    wait_until([&] { return refused() >= 1; });
    EXPECT_EQ(refused(), 1U) << "a standby under other rules was taken";
    EXPECT_FALSE(primary->replica_connected());
    standby.stop();

    FakeStandby silent{endpoint.connect()};
    silent.send(ReplicationMessage::HELLO, -1, {});
    wait_until([&] { return refused() >= 2; });
    EXPECT_EQ(refused(), 2U) << "a greeting without a fingerprint was taken";
    silent.close();

    auto same_core = make_standby_core(Shape{});
    StandbyReplica same{*same_core, nullptr, StandbyReplica::Config{}};
    same.start(endpoint.connect());
    wait_until([&] { return primary->replica_connected(); });
    EXPECT_TRUE(primary->replica_connected()) << "a standby under the same rules was refused";
    same.stop();
    EXPECT_EQ(primary->replicator()->counters().broken, 0U);
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Replication, DamagedBytesFromAStandbyDropTheLinkNotThePrimary) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 50ms);
    primary->start();
    std::unique_ptr<ReplicationLink> link = endpoint.connect();
    FakeStandby standby{std::move(link)};
    standby.send(ReplicationMessage::HELLO, -1, test_hello());
    wait_until([&] { return primary->replica_connected(); });
    ASSERT_TRUE(primary->replica_connected());

    standby.send_raw(damaged_hello());
    wait_until([&] {
        return primary->replicator()->counters().broken > 0 && !primary->replica_connected();
    });
    EXPECT_EQ(primary->replicator()->counters().broken, 1U);
    EXPECT_FALSE(primary->replica_connected());
    testing::PipelinedFeed feed{*primary};
    EXPECT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Replication, AFrameLargerThanTheRetainedCopyFailsThePrimary) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{}, 64, 1'024, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    static_cast<void>(primary->await(send_all(*primary, feed, setup_stream())));
    wait_until([&] { return primary->failed(); });
    ASSERT_TRUE(primary->failed());
    EXPECT_NE(primary->failure().what.find("larger than the retained copy"), std::string::npos)
        << primary->failure().what;
    primary->stop();
}

TEST(Metrics, ACoreThatDoesNotReplicateSaysNothingOfReplication) {
    auto core = make_standby_core(Shape{});
    const Exposition exposition{primary_metrics(*core)};
    EXPECT_TRUE(exposition.well_formed);
    EXPECT_TRUE(exposition.typed.contains("oeme_journal_bytes_total"));
    EXPECT_FALSE(exposition.typed.contains("oeme_epoch"));
    EXPECT_FALSE(exposition.typed.contains("oeme_replication_connected"));
}

TEST(Replication, OverTcpOnLoopback) {
    TcpEndpoint endpoint{0, "127.0.0.1"};
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{2, 2});
    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    std::unique_ptr<ReplicationLink> link = tcp_connect("127.0.0.1", endpoint.port());
    ASSERT_NE(link, nullptr);
    standby.start(std::move(link));

    primary->start();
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
}

TEST(Replication, AnEndpointThatCannotListenSaysWhy) {
    TcpEndpoint first{0, "127.0.0.1"};
    try {
        TcpEndpoint second{first.port(), "127.0.0.1"};
        ADD_FAILURE() << "two endpoints listen on port " << first.port();
    } catch (const std::system_error& error) {
        EXPECT_EQ(error.code(), std::errc::address_in_use) << error.what();
    }
    try {
        TcpEndpoint nowhere{0, "not-an-address"};
        ADD_FAILURE() << "an endpoint listens on no address";
    } catch (const std::system_error& error) {
        EXPECT_EQ(error.code(), std::errc::invalid_argument) << error.what();
    }
}

TEST(NextRun, AStandbyThatHoldsTheRunsLastCommandInAnotherStateIsSeeded) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 50ms);
    ASSERT_EQ(primary->add_symbol(symbol_at(kSymbolCount)), CommandResultCode::SUCCESS);
    primary->set_epoch(2);
    primary->set_previous_run(1, -1);
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.epoch = 1}, -1};
    primary->start();
    standby.start(endpoint.connect());
    for (int i = 0; i < 500 && !standby.disconnected(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
    EXPECT_EQ(standby.turn(), StandbyReplica::Turn::SEED);
    EXPECT_NE(standby.turn_reason().find("another state"), std::string::npos)
        << standby.turn_reason();
    primary->stop();
}

TEST(StandbyReplica, AHandoverAtACommandItDoesNotHoldIsAFailureNotATakeover) {
    for (const std::int64_t handover : {std::int64_t{0}, std::int64_t{5}}) {
        auto [primary_end, standby_end] = memory_link_pair();
        FakePrimary primary{std::move(primary_end)};
        auto core = make_standby_core(Shape{});
        StandbyReplica standby{*core, nullptr, StandbyReplica::Config{}};
        standby.start(std::move(standby_end));
        ASSERT_TRUE(primary.next().has_value());
        primary.send(ReplicationMessage::FRAME, 0, one_user_frame(500, 0));
        primary.send(ReplicationMessage::HANDOVER, handover, {});
        wait_until(
            [&] { return standby.failed() || standby.turn() != StandbyReplica::Turn::NONE; });
        if (handover == 0) {
            EXPECT_EQ(standby.turn(), StandbyReplica::Turn::PROMOTE) << standby.failure();
            EXPECT_FALSE(standby.failed()) << standby.failure();
        } else {
            EXPECT_NE(standby.turn(), StandbyReplica::Turn::PROMOTE);
            ASSERT_TRUE(standby.failed());
            EXPECT_NE(standby.failure().find("handover"), std::string::npos) << standby.failure();
        }
        standby.stop();
    }
}

std::pair<std::int64_t, std::uint64_t> journal_of_a_run(FileSnapshotStorage& journal) {
    EXPECT_TRUE(journal.start_journal(0));
    auto primary = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                             .matching_shards = 1,
                                             .risk_shards = 1,
                                             .journaling_enabled = true,
                                             .msgs_in_group_limit = 4});
    primary->set_storage(journal);
    add_symbols(*primary);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    std::int64_t last = send_all(*primary, feed, setup_stream());
    EXPECT_TRUE(primary->await(last));
    for (int i = 0; i < 8; ++i) {
        // 39 commands a part put no time tick after the last order: the last sequence is journaled.
        last = send_all(*primary, feed,
                        trading_stream(300 + static_cast<std::uint64_t>(i), 39, 1'000 + 1'000 * i));
        EXPECT_TRUE(primary->await(last));
    }
    const std::uint64_t fingerprint = primary->fingerprint();
    primary->stop();
    return {last, fingerprint};
}

std::unique_ptr<TcpEndpoint> loopback() {
    return std::make_unique<TcpEndpoint>(std::uint16_t{0}, "127.0.0.1");
}

TEST(JournalShipper, SendsAReplicaOnlyWhatIsAnsweredThenTheRestAsItIsAnswered) {
    oeme::test::TempFolder folder{"shipper_answered"};
    FileSnapshotStorage journal{folder.path(), "primary"};
    const auto [end, fingerprint] = journal_of_a_run(journal);
    ASSERT_GT(end, 100);
    std::atomic<std::int64_t> answered{end / 2};
    JournalShipper shipper{JournalShipper::Config{.epoch = 1, .fingerprint = fingerprint},
                           loopback(), journal,
                           JournalShipper::Sources{.answered = [&] { return answered.load(); }}};
    shipper.start();
    auto core = make_standby_core(Shape{});
    StandbyReplica replica{*core, nullptr, StandbyReplica::Config{.epoch = 1}};
    replica.start(tcp_connect("127.0.0.1", shipper.port(), 1s));
    wait_until([&] { return replica.received() >= 0; });
    std::this_thread::sleep_for(300ms);
    EXPECT_GE(replica.received(), 0) << "nothing answered was sent";
    EXPECT_LE(replica.received(), end / 2) << "a frame not yet answered was sent";
    EXPECT_EQ(shipper.counters().connected, 1U);
    EXPECT_EQ(shipper.counters().behind, replica.received());

    answered.store(end);
    wait_until([&] { return replica.received() >= end; });
    EXPECT_EQ(replica.received(), end);
    EXPECT_GT(shipper.counters().frames, 1U);
    EXPECT_GT(shipper.counters().bytes, 0U);
    replica.stop();
    shipper.stop();
    EXPECT_FALSE(replica.failed()) << replica.failure();
    EXPECT_EQ(shipper.counters().refused, 0U);
}

TEST(JournalShipper, RefusesAReplicaOfANewerEpochAndOnePastItsLimit) {
    oeme::test::TempFolder folder{"shipper_refused"};
    FileSnapshotStorage journal{folder.path(), "primary"};
    const auto [end, fingerprint] = journal_of_a_run(journal);
    const JournalShipper::Sources sources{.answered = [last = end] { return last; }};
    {
        JournalShipper shipper{JournalShipper::Config{.epoch = 1, .fingerprint = fingerprint},
                               loopback(), journal, sources};
        shipper.start();
        auto core = make_standby_core(Shape{});
        StandbyReplica newer{*core, nullptr, StandbyReplica::Config{.epoch = 2}};
        newer.start(tcp_connect("127.0.0.1", shipper.port(), 1s));
        wait_until([&] { return shipper.counters().refused >= 1; });
        std::this_thread::sleep_for(200ms);
        EXPECT_EQ(shipper.counters().refused, 1U);
        EXPECT_EQ(shipper.counters().frames, 0U);
        EXPECT_EQ(shipper.counters().connected, 0U);
        EXPECT_EQ(newer.received(), -1);
        newer.stop();
        shipper.stop();
    }
    {
        JournalShipper shipper{
            JournalShipper::Config{.epoch = 1, .fingerprint = fingerprint, .max_replicas = 1},
            loopback(), journal, sources};
        shipper.start();
        auto first_core = make_standby_core(Shape{});
        StandbyReplica first{*first_core, nullptr, StandbyReplica::Config{.epoch = 1}};
        first.start(tcp_connect("127.0.0.1", shipper.port(), 1s));
        wait_until([&] { return first.received() >= end; });
        ASSERT_EQ(first.received(), end);
        auto second_core = make_standby_core(Shape{});
        StandbyReplica second{*second_core, nullptr, StandbyReplica::Config{.epoch = 1}};
        second.start(tcp_connect("127.0.0.1", shipper.port(), 1s));
        wait_until([&] { return shipper.counters().refused >= 1; });
        EXPECT_EQ(shipper.counters().refused, 1U);
        EXPECT_EQ(shipper.counters().connected, 1U);
        EXPECT_EQ(second.received(), -1);
        second.stop();
        first.stop();
        shipper.stop();
        EXPECT_FALSE(first.failed()) << first.failure();
    }
}

} // namespace
} // namespace oeme::core
