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

TEST(StandbySnapshot, EachLoadsIntoTheStateItWasTakenIn) {
    MemorySnapshotStorage store;
    static_cast<void>(run_with_snapshots(store, Shape{2, 2}, 4'000, 31));
    const std::vector<std::int64_t> ids = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    ASSERT_GE(ids.size(), 2U);
    for (const std::int64_t id : ids) {
        auto core = make_standby_core(Shape{2, 2});
        const auto descriptor = core->recover_stopped(store, id);
        ASSERT_TRUE(descriptor.has_value()) << id;
        EXPECT_EQ(descriptor->sequence, id);
        EXPECT_EQ(core->replayed(), id);
        EXPECT_EQ(core->state_hash_stopped().hashes, descriptor->hash.hashes) << id;
    }
}

TEST(StandbySnapshot, AnyOfThemAndTheJournalAfterItEndInThePrimarysState) {
    MemorySnapshotStorage store;
    const auto expected = run_with_snapshots(store, Shape{1, 2}, 4'000, 41);
    for (const std::int64_t id : store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0)) {
        auto core = make_standby_core(Shape{1, 2});
        ASSERT_TRUE(core->recover_stopped(store, id).has_value()) << id;
        ASSERT_TRUE(core->replay_journal_after(store, 0)) << id;
        core->settle_replay();
        EXPECT_EQ(core->state_hash_stopped().hashes, expected) << id;
    }
}

TEST(StandbySnapshot, ANewerSnapshotThatIsNotWholeIsPassedOver) {
    MemorySnapshotStorage store;
    const auto expected = run_with_snapshots(store, Shape{1, 1}, 3'000, 51);
    const std::int64_t newest = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).back();
    ASSERT_TRUE(store.drop_snapshot(newest));
    std::vector<std::byte> junk(8, std::byte{0x5A});
    ASSERT_TRUE(store.store(newest + 1'000'000, newest + 1'000'000, 0, SnapshotModule::RISK_ENGINE,
                            0, junk));
    const std::int64_t before = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).back();
    const std::optional<std::vector<std::byte>> descriptor =
        store.load(before, SnapshotModule::DESCRIPTOR, 0);
    ASSERT_TRUE(descriptor.has_value());
    const std::int64_t damaged = newest + 2'000'000;
    ASSERT_TRUE(store.store(damaged, before, 0, SnapshotModule::RISK_ENGINE, 0, junk));
    ASSERT_TRUE(store.store(damaged, before, 0, SnapshotModule::DESCRIPTOR, 0, *descriptor));
    ASSERT_EQ(store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).back(), damaged);
    auto core = make_standby_core(Shape{1, 1});
    const std::optional<std::int64_t> held = StandbyReplica::restore(*core, store, 0);
    ASSERT_TRUE(held.has_value());
    core->settle_replay();
    EXPECT_EQ(core->state_hash_stopped().hashes, expected);
}

TEST(StandbySnapshot, AFrameAppliedTwiceAppliesOnce) {
    MemorySnapshotStorage store;
    const auto expected = run_with_snapshots(store, Shape{1, 1}, 2'000, 61);
    const std::optional<std::vector<std::byte>> journal = store.read_journal(0);
    ASSERT_TRUE(journal.has_value());
    auto core = make_standby_core(Shape{1, 1});
    ASSERT_TRUE(core->apply_journal_frame(*journal));
    const std::int64_t held = core->replayed();
    ASSERT_TRUE(core->apply_journal_frame(*journal));
    EXPECT_EQ(core->replayed(), held);
    core->settle_replay();
    EXPECT_EQ(core->state_hash_stopped().hashes, expected);
}

TEST(StandbySnapshot, IsTakenOnlyAtAGroupBoundary) {
    MemorySnapshotStorage store;
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 1'000, 71));
    const std::optional<std::vector<std::byte>> journal = store.read_journal(0);
    ASSERT_TRUE(journal.has_value());
    auto core = make_standby_core(Shape{1, 1});
    ASSERT_TRUE(core->apply_journal_frame(*journal));
    MemorySnapshotStorage elsewhere;
    EXPECT_FALSE(core->snapshot_stopped(elsewhere, 1, 0)) << "taken with a group held";
    core->settle_replay();
    EXPECT_TRUE(core->snapshot_stopped(elsewhere, 1, 0));
    auto other = make_standby_core(Shape{1, 1});
    int calls = 0;
    ASSERT_TRUE(other->apply_journal_frame(*journal, [&] {
        ++calls;
        return other->snapshot_stopped(elsewhere, 2, 0);
    }));
    EXPECT_EQ(calls, 1);
    EXPECT_TRUE(elsewhere.exists(2, SnapshotModule::DESCRIPTOR, 0));
    auto third = make_standby_core(Shape{1, 1});
    EXPECT_FALSE(third->apply_journal_frame(*journal, [] { return false; }));
}

TEST(StandbySnapshot, EveryOneEndsAGroupOfTheStream) {
    // Frames do not follow groups: one that begins inside a group leaves the snapshot to its end.
    MemorySnapshotStorage store;
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 4'000, 75));
    const std::optional<std::vector<std::byte>> journal = store.read_journal(0);
    ASSERT_TRUE(journal.has_value());
    std::vector<std::pair<std::int64_t, std::int64_t>> groups;
    static_cast<void>(
        read_journal(*journal, [&groups](const OrderCommand& cmd, std::int64_t sequence) {
            if (cmd.command != OrderCommandType::PERSIST_STATE_RISK) {
                groups.emplace_back(sequence, cmd.events_group);
            }
        }));
    const std::vector<std::int64_t> ids = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    ASSERT_GE(ids.size(), 2U);
    for (const std::int64_t id : ids) {
        const auto at =
            std::ranges::find(groups, id, &std::pair<std::int64_t, std::int64_t>::first);
        ASSERT_NE(at, groups.end()) << id;
        if (std::next(at) != groups.end()) {
            EXPECT_NE(std::next(at)->second, at->second)
                << "snapshot " << id << " inside group " << at->second;
        }
    }
}

TEST(StandbySnapshot, PartsACrashLeftUnderItsIdAreClearedFirst) {
    MemorySnapshotStorage first;
    static_cast<void>(run_with_snapshots(first, Shape{1, 1}, 2'000, 77));
    std::int64_t end = -1;
    static_cast<void>(
        read_journal(*first.read_journal(0),
                     [&end](const OrderCommand&, std::int64_t sequence) { end = sequence; }));
    ASSERT_GT(end, 0);
    MemorySnapshotStorage store;
    const std::vector<std::byte> junk(8, std::byte{0x5A});
    for (std::int64_t id = 0; id <= end + 64; ++id) {
        ASSERT_TRUE(store.store(id, id, 0, SnapshotModule::RISK_ENGINE, 0, junk));
    }
    const auto expected = run_with_snapshots(store, Shape{1, 1}, 2'000, 77);
    for (const std::int64_t id : store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0)) {
        auto core = make_standby_core(Shape{1, 1});
        ASSERT_TRUE(core->recover_stopped(store, id).has_value()) << id;
    }
    auto core = make_standby_core(Shape{1, 1});
    ASSERT_TRUE(StandbyReplica::restore(*core, store, 0).has_value());
    core->settle_replay();
    EXPECT_EQ(core->state_hash_stopped().hashes, expected);
}

TEST(StandbySnapshot, ARestartedStandbyComesBackFromItsSnapshotAndItsJournal) {
    oeme::test::TempFolder folder{"standby_restart"};
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{2, 2});
    primary->start();
    testing::PipelinedFeed feed{*primary};

    std::int64_t first_life = -1;
    {
        FileSnapshotStorage store{folder.path(), "standby"};
        store.set_max_journal_file_size(16 * 1024);
        ASSERT_TRUE(store.start_journal(0));
        auto core = make_standby_core(Shape{2, 2});
        StandbyReplica standby{
            *core, &store,
            StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}};
        standby.start(endpoint.connect());
        ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
        for (int i = 0; i < 4; ++i) {
            clock.advance(1h);
            const std::int64_t sent = send_all(
                *primary, feed,
                trading_stream(80 + static_cast<std::uint64_t>(i), 1'500, 1'000 + 100'000 * i));
            ASSERT_TRUE(primary->await(sent));
            wait_until([&] { return standby.applied() >= sent; });
        }
        standby.stop();
        ASSERT_FALSE(standby.failed()) << standby.failure();
        ASSERT_GE(standby.counters().snapshots, 1U);
        first_life = standby.received();
        EXPECT_GT(store.journal_partitions(0).size(), 2U);
    }

    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(16 * 1024);
    auto core = make_standby_core(Shape{2, 2});
    const std::optional<std::int64_t> held = StandbyReplica::restore(*core, store, 0);
    ASSERT_TRUE(held.has_value());
    EXPECT_GE(*held, store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).back());
    EXPECT_LE(*held, first_life);
    const std::size_t partitions = store.journal_partitions(0).size();
    ASSERT_TRUE(store.start_journal(0));
    StandbyReplica standby{
        *core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}, *held};
    standby.start(endpoint.connect());
    clock.advance(1h);
    const std::int64_t last = send_all(*primary, feed, trading_stream(90, 3'000, 900'000));
    ASSERT_TRUE(primary->await(last));
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    core->settle_replay();
    EXPECT_EQ(core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
    EXPECT_GT(store.journal_partitions(0).size(), partitions)
        << "written into a partition already there";

    auto again = make_standby_core(Shape{2, 2});
    ASSERT_TRUE(StandbyReplica::restore(*again, store, 0).has_value());
    again->settle_replay();
    EXPECT_EQ(again->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

class OutcomesRefused final : public SnapshotStorage {
public:
    std::atomic<bool> refuse{false};

    [[nodiscard]] bool store(std::int64_t id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        if (refuse.load() && module == SnapshotModule::SESSIONS && instance == 1) {
            return false;
        }
        return inner_.store(id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return inner_.load(id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return inner_.exists(id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t id) override { return inner_.start_journal(id); }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return inner_.append_journal(block);
    }
    [[nodiscard]] bool append_journal_unsynced(std::span<const std::byte> block) override {
        return inner_.append_journal_unsynced(block);
    }
    [[nodiscard]] bool sync_journal() override { return inner_.sync_journal(); }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t id) override {
        return inner_.read_journal(id);
    }
    [[nodiscard]] std::optional<std::vector<std::vector<std::byte>>> read_journal_parts(
        std::int64_t id) override {
        return inner_.read_journal_parts(id);
    }
    [[nodiscard]] bool discard_journal(std::int64_t id) override {
        return inner_.discard_journal(id);
    }
    [[nodiscard]] std::vector<std::int32_t> journal_partitions(std::int64_t base) override {
        return inner_.journal_partitions(base);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal_partition(
        std::int64_t base,
        std::int32_t partition) override {
        return inner_.read_journal_partition(base, partition);
    }
    [[nodiscard]] std::optional<std::int64_t> journal_base_now() override {
        return inner_.journal_base_now();
    }

private:
    MemorySnapshotStorage inner_;
};

TEST(StandbySnapshot, APrimarysSnapshotThatFailsLeavesBothRestartsWhole) {
    MemoryEndpoint endpoint;
    OutcomesRefused primary_store;
    auto primary = make_primary(primary_store, endpoint, Shape{1, 2});
    primary->start();
    testing::PipelinedFeed feed{*primary};
    MemorySnapshotStorage store;
    ManualClock clock;
    {
        ASSERT_TRUE(store.start_journal(0));
        auto core = make_standby_core(Shape{1, 2});
        StandbyReplica standby{
            *core, &store,
            StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}};
        standby.start(endpoint.connect());
        ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
        ASSERT_EQ(primary->snapshot(1, 1), CommandResultCode::SUCCESS);
        clock.advance(1h);
        const std::int64_t sent = send_all(*primary, feed, trading_stream(61, 1'500, 1'000));
        ASSERT_TRUE(primary->await(sent));
        wait_until([&] { return standby.applied() >= sent; });
        primary_store.refuse.store(true);
        EXPECT_NE(primary->snapshot(2, 2), CommandResultCode::SUCCESS);
        primary_store.refuse.store(false);
        clock.advance(1h);
        const std::int64_t after = send_all(*primary, feed, trading_stream(62, 1'500, 200'000));
        ASSERT_TRUE(primary->await(after));
        wait_until([&] { return standby.applied() >= after; });
        standby.stop();
        ASSERT_FALSE(standby.failed()) << standby.failure();
        ASSERT_GE(standby.counters().snapshots, 1U);
    }
    ASSERT_FALSE(primary->failed()) << primary->failure().what;

    auto core = make_standby_core(Shape{1, 2});
    const std::optional<std::int64_t> held = StandbyReplica::restore(*core, store, 0);
    ASSERT_TRUE(held.has_value());
    ASSERT_TRUE(store.start_journal(0));
    StandbyReplica standby{
        *core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}, *held};
    standby.start(endpoint.connect());
    clock.advance(1h);
    const std::int64_t sent = send_all(*primary, feed, trading_stream(63, 1'500, 400'000));
    ASSERT_TRUE(primary->await(sent));
    wait_until([&] { return standby.applied() >= sent; });
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    core->settle_replay();
    const auto expected = primary->state_hash_stopped().hashes;
    EXPECT_EQ(core->state_hash_stopped().hashes, expected) << "the standby";

    EXPECT_FALSE(primary_store.exists(2, SnapshotModule::DESCRIPTOR, 0));
    auto recovered = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                             .matching_shards = 2,
                                             .risk_shards = 1,
                                             .journaling_enabled = true});
    recovered->set_storage(primary_store);
    add_symbols(*recovered);
    ASSERT_TRUE(recovered->recover(1));
    EXPECT_EQ(recovered->state_hash_stopped().hashes, expected) << "the primary's own recovery";
}

class PartitionSyncs final : public JournalObserver {
public:
    std::vector<std::filesystem::path> files;
    int fail = 0;
    void before_sync(const std::filesystem::path& file,
                     std::uint64_t synced,
                     std::uint64_t) override {
        EXPECT_EQ(synced, 0U) << "a partition found at a start is not known to be synced";
        files.push_back(file);
    }
    int fail_sync() override { return fail; }
};

TEST(StandbySnapshot, ARestartedStandbySyncsTheJournalItFoundBeforeItSaysItHoldsIt) {
    oeme::test::TempFolder folder{"standby_sync_found"};
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2});
    primary->start();
    testing::PipelinedFeed feed{*primary};
    {
        FileSnapshotStorage store{folder.path(), "standby"};
        store.set_max_journal_file_size(16 * 1024);
        ASSERT_TRUE(store.start_journal(0));
        auto core = make_standby_core(Shape{1, 2});
        StandbyReplica standby{*core, &store,
                               StandbyReplica::Config{.snapshot_every = 0ms, .keep_snapshots = 0}};
        standby.start(endpoint.connect());
        ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
        ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(17, 1'500, 1'000))));
        standby.stop();
        ASSERT_FALSE(standby.failed()) << standby.failure();
    }
    primary->stop();

    FileSnapshotStorage store{folder.path(), "standby"};
    const std::vector<std::int32_t> partitions = store.journal_partitions(0);
    ASSERT_GT(partitions.size(), 1U);
    PartitionSyncs syncs;
    store.set_journal_observer(&syncs);
    auto core = make_standby_core(Shape{1, 2});
    ASSERT_TRUE(StandbyReplica::restore(*core, store, 0).has_value());
    std::vector<std::filesystem::path> expected;
    for (const std::int32_t partition : partitions) {
        expected.push_back(store.journal_path(0, partition));
    }
    EXPECT_EQ(syncs.files, expected) << "every partition of the base, before the restore answers";

    syncs.files.clear();
    syncs.fail = EIO;
    auto again = make_standby_core(Shape{1, 2});
    try {
        static_cast<void>(StandbyReplica::restore(*again, store, 0));
        ADD_FAILURE() << "a restore whose journal could not be synced answered";
    } catch (const std::system_error& error) {
        EXPECT_EQ(error.code(), std::error_code(EIO, std::generic_category())) << error.what();
    }
    EXPECT_EQ(syncs.files.size(), 1U) << "nothing after the first failure";
}

TEST(StandbySnapshot, ARestartedStandbysIntervalRunsFromItsNewestSnapshotNotFromTheStart) {
    oeme::test::TempFolder folder{"standby_interval"};
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2});
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const StandbyReplica::Config hourly{.snapshot_every = std::chrono::hours{1},
                                        .keep_snapshots = 0};
    const auto life = [&](std::uint64_t seed, std::int32_t commands) {
        FileSnapshotStorage store{folder.path(), "standby"};
        auto core = make_standby_core(Shape{1, 2});
        const std::optional<std::int64_t> held = StandbyReplica::restore(*core, store, 0);
        EXPECT_TRUE(held.has_value());
        EXPECT_TRUE(store.start_journal(0));
        StandbyReplica standby{*core, &store, hourly, held.value_or(-1)};
        standby.start(endpoint.connect());
        if (seed == 0) {
            EXPECT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
        }
        EXPECT_TRUE(primary->await(send_all(
            *primary, feed,
            trading_stream(seed, commands, 1'000 + 100'000 * static_cast<std::int64_t>(seed)))));
        EXPECT_TRUE(primary->probe_replica(10s).value_or(false));
        if (seed == 2) {
            primary->stop();
        }
        standby.stop();
        EXPECT_FALSE(standby.failed()) << standby.failure();
        return std::pair{standby.counters().snapshots,
                         store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).size()};
    };
    EXPECT_EQ(life(0, 1'500), (std::pair<std::uint64_t, std::size_t>{0, 0}));
    EXPECT_EQ(life(1, 1'500), (std::pair<std::uint64_t, std::size_t>{1, 1}));
    EXPECT_EQ(life(2, 1'500), (std::pair<std::uint64_t, std::size_t>{0, 1}));
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(StandbySnapshot, AJournalThatBeginsAfterTheSnapshotIsRefused) {
    oeme::test::TempFolder folder{"standby_gap"};
    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 4'000, 95));
    const std::int64_t oldest = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).front();
    const auto first_record = [&](std::int32_t partition) {
        std::int64_t first = -1;
        const std::optional<std::vector<std::byte>> bytes =
            store.read_journal_partition(0, partition);
        static_cast<void>(
            read_journal(*bytes, [&first](const OrderCommand&, std::int64_t sequence) {
                if (first < 0) {
                    first = sequence;
                }
            }));
        return first;
    };
    bool cut = false;
    for (const std::int32_t partition : store.journal_partitions(0)) {
        if (first_record(partition) > oldest + 1) {
            cut = true;
            break;
        }
        ASSERT_TRUE(store.drop_journal_partition(0, partition));
    }
    ASSERT_TRUE(cut) << "no partition begins after the oldest snapshot";
    auto core = make_standby_core(Shape{1, 1});
    ASSERT_TRUE(core->recover_stopped(store, oldest).has_value());
    EXPECT_FALSE(core->replay_journal_after(store, 0));
}

} // namespace
} // namespace oeme::core
