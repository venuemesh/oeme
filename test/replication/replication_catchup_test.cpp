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
#include <functional>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <algorithm>
#include <memory>
#include <mutex>
#include <random>
#include <stop_token>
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

TEST(CatchUp, AStandbyBehindTheRetainedCopyIsSentTheJournalFirst) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{2, 2}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(101, 30'000, 1'000))));
    ASSERT_GT(primary->replicator()->counters().evicted, 0U) << "the retained copy let nothing go";

    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    const std::optional<bool> early = primary->probe_replica(10s);
    ASSERT_TRUE(early.has_value()) << "no answer to a probe asked during the catch-up";
    EXPECT_TRUE(*early);
    wait_until([&] { return primary->replica_connected(); });
    ASSERT_TRUE(primary->replica_connected()) << "never brought up to date";
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    wait_until([&] { return !primary->replicator()->degraded(); });
    EXPECT_FALSE(primary->replicator()->degraded());
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(102, 3'000, 500'000))));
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

TEST(CatchUp, AStandbyThatHoldsNothingIsServedThoughTheJournalBeginsAfterAQuery) {
    // A query takes sequence 0 without being journaled: the run's journal begins at 1.
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 1}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    OrderCommand query{};
    query.command = OrderCommandType::ORDER_BOOK_REQUEST;
    query.symbol = kFirstSymbol;
    query.size = 1;
    static_cast<void>(feed.send(query));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(103, 30'000, 1'000))));
    ASSERT_GT(primary->replicator()->counters().evicted, 0U) << "the retained copy let nothing go";
    const std::optional<std::int64_t> first = journal_first_record(primary_journal, 0, 1);
    ASSERT_TRUE(first.has_value());
    ASSERT_GT(*first, 0) << "the query's sequence is not in the journal";

    auto standby_core = make_standby_core(Shape{1, 1});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    wait_until([&] { return primary->replica_connected(); });
    EXPECT_TRUE(primary->replica_connected()) << "never brought up to date";
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    EXPECT_EQ(primary->replicator()->counters().refused, 0U);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(CatchUp, AStandbyBroughtUpFromTheJournalHearsItsPrimaryBeforeItsFirstFrame) {
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 1}, 384 * 1024, 65'536,
                                kDegrade, 50ms, &clock);
    std::jthread ticking{[&clock](const std::stop_token& stop) {
        while (!stop.stop_requested()) {
            clock.advance(5ms);
            std::this_thread::sleep_for(1ms);
        }
    }};
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const std::int64_t held = send_all(*primary, feed, trading_stream(103, 10'000, 1'000));
    ASSERT_TRUE(primary->await(held));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(104, 30'000, 300'000))));
    ticking.request_stop();
    ticking.join();
    ASSERT_GT(primary->replicator()->counters().evicted, 0U) << "the retained copy let nothing go";
    clock.advance(1s);

    FakeStandby back{endpoint.connect()};
    back.send(ReplicationMessage::HELLO, held, test_hello());
    const std::optional<ReplicationHeader> first = back.next();
    ASSERT_TRUE(first.has_value()) << "not taken";
    EXPECT_EQ(first->type, ReplicationMessage::HEARTBEAT)
        << "a frame, or nothing, before it was heard";
    std::optional<ReplicationHeader> then = back.next();
    while (then.has_value() && then->type == ReplicationMessage::HEARTBEAT) {
        then = back.next();
    }
    ASSERT_TRUE(then.has_value());
    EXPECT_EQ(then->type, ReplicationMessage::FRAME);
    EXPECT_GT(then->sequence, held);
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    back.close();
    primary->stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(CatchUp, AStandbyThatLostWhatItHadAcknowledgedComesBackFromItsSnapshot) {
    oeme::test::TempFolder folder{"standby_lost_tail"};
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2});
    primary->start();
    testing::PipelinedFeed feed{*primary};
    std::int64_t acknowledged = -1;
    {
        FileSnapshotStorage store{folder.path(), "standby"};
        store.set_max_journal_file_size(16 * 1024);
        ASSERT_TRUE(store.start_journal(0));
        auto core = make_standby_core(Shape{1, 2});
        StandbyReplica standby{
            *core, &store,
            StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}};
        standby.start(endpoint.connect());
        ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
        for (int i = 0; i < 6; ++i) {
            clock.advance(1h);
            const std::int64_t sent = send_all(
                *primary, feed,
                trading_stream(110 + static_cast<std::uint64_t>(i), 1'500, 1'000 + 100'000 * i));
            ASSERT_TRUE(primary->await(sent));
            wait_until([&] { return standby.applied() >= sent; });
        }
        acknowledged = primary->stage_positions().replicated;
        standby.stop();
        ASSERT_GE(standby.counters().snapshots, 1U);
    }
    {
        FileSnapshotStorage store{folder.path(), "standby"};
        std::vector<std::int32_t> partitions = store.journal_partitions(0);
        ASSERT_GE(partitions.size(), 3U);
        ASSERT_TRUE(store.drop_journal_partition(0, partitions.back()));
        partitions.pop_back();
        const std::filesystem::path torn = store.journal_path(0, partitions.back());
        std::filesystem::resize_file(torn, std::filesystem::file_size(torn) / 2);
    }

    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(16 * 1024);
    auto core = make_standby_core(Shape{1, 2});
    const std::optional<std::int64_t> held = StandbyReplica::restore(*core, store, 0);
    ASSERT_TRUE(held.has_value());
    ASSERT_LT(*held, acknowledged) << "the journal was not cut short of what was acknowledged";
    ASSERT_TRUE(store.start_journal(0));
    StandbyReplica standby{
        *core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}, *held};
    standby.start(endpoint.connect());
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(120, 2'000, 900'000))));
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    core->settle_replay();
    EXPECT_EQ(core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);

    auto again = make_standby_core(Shape{1, 2});
    ASSERT_TRUE(StandbyReplica::restore(*again, store, 0).has_value());
    again->settle_replay();
    EXPECT_EQ(again->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

TEST(CatchUp, AStandbyWhoseGapTheJournalNoLongerHoldsIsRefused) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 1}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_EQ(primary->snapshot(7, 1'700'000'100'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(130, 30'000, 1'000))));
    ASSERT_GT(primary->replicator()->counters().evicted, 0U);
    ASSERT_TRUE(primary_journal.discard_journal(0));
    ASSERT_EQ(journal_bases(primary_journal), std::vector<std::int64_t>{7});

    auto standby_core = make_standby_core(Shape{1, 1});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    wait_until([&] { return primary->replicator()->counters().refused > 0; });
    EXPECT_EQ(primary->replicator()->counters().refused, 1U);
    wait_until([&] { return standby.disconnected(); });
    EXPECT_TRUE(standby.disconnected());
    EXPECT_FALSE(primary->replica_connected());
    standby.stop();
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(CatchUp, AStandbyAwayAcrossSnapshotsIsBroughtUpFromTheBasesBeforeThem) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{2, 2}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(140, 10'000, 1'000))));
    ASSERT_EQ(primary->snapshot(7, 1'700'000'100'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(141, 10'000, 300'000))));
    ASSERT_EQ(primary->snapshot(8, 1'700'000'200'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(142, 10'000, 600'000))));
    ASSERT_GT(primary->replicator()->counters().evicted, 0U) << "the retained copy let nothing go";
    ASSERT_EQ(journal_bases(primary_journal), (std::vector<std::int64_t>{0, 7, 8}));

    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    wait_until([&] { return primary->replica_connected(); });
    ASSERT_TRUE(primary->replica_connected()) << "refused, or never brought up to date";
    EXPECT_EQ(primary->replicator()->counters().refused, 0U);
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(143, 2'000, 900'000))));
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

TEST(CatchUp, AStandbyWhosePlaceIsInAnOlderBaseIsSentFromThere) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{1, 1}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const std::int64_t held = send_all(*primary, feed, trading_stream(144, 5'000, 1'000));
    ASSERT_TRUE(primary->await(held));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(145, 5'000, 300'000))));
    ASSERT_EQ(primary->snapshot(7, 1'700'000'100'000), CommandResultCode::SUCCESS);
    const std::int64_t last = send_all(*primary, feed, trading_stream(146, 20'000, 600'000));
    ASSERT_TRUE(primary->await(last));
    ASSERT_GT(primary->replicator()->counters().evicted, 0U);

    FakeStandby back{endpoint.connect()};
    back.send(ReplicationMessage::HELLO, held, test_hello());
    std::int64_t first = -1;
    std::int64_t newest = held;
    while (!primary->replica_connected()) {
        const std::optional<ReplicationHeader> message = back.next();
        ASSERT_TRUE(message.has_value()) << "refused, or stopped short at " << newest;
        if (message->type == ReplicationMessage::FRAME) {
            if (first < 0) {
                first = message->sequence;
            }
            EXPECT_GT(message->sequence, newest) << "sent again, or out of order";
            newest = message->sequence;
        }
    }
    EXPECT_GT(first, held);
    EXPECT_EQ(primary->replicator()->counters().refused, 0U);
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    back.close();
    primary->stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(JournalReader, ABaseThatFollowsAnotherIsReadOnlyFromItsFirstPartition) {
    oeme::test::TempFolder folder{"reader_next_base"};
    FileSnapshotStorage store{folder.path(), "primary"};
    store.set_max_journal_file_size(1024);
    ASSERT_TRUE(store.start_journal(7));
    const std::vector<std::byte> block(700, std::byte{1});
    for (int i = 0; i < 8; ++i) {
        ASSERT_TRUE(store.append_journal(block));
    }
    const std::vector<std::int32_t> partitions = store.journal_partitions(7);
    ASSERT_GE(partitions.size(), 3U);
    ASSERT_EQ(partitions.front(), 1);
    EXPECT_TRUE(JournalReader(store, 7).begin_at_start());
    ASSERT_TRUE(store.drop_journal_partition(7, 1));
    EXPECT_FALSE(JournalReader(store, 7).begin_at_start());
    EXPECT_FALSE(JournalReader(store, 9).begin_at_start()) << "a base with no journal";
}

TEST(JournalReader, ReadsEveryFrameAcrossPartitionsAndPassesOverATornTail) {
    oeme::test::TempFolder folder{"journal_reader"};
    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 3'000, 140));
    const std::vector<std::int32_t> partitions = store.journal_partitions(0);
    ASSERT_GE(partitions.size(), 3U);
    const auto read_all = [&store](std::int64_t from, std::vector<std::int64_t>& lasts) {
        JournalReader reader{store, 0};
        if (!reader.seek(from)) {
            return JournalReader::Next::DAMAGED;
        }
        JournalReader::Frame frame;
        JournalReader::Next next = JournalReader::Next::FRAME;
        while ((next = reader.next(frame)) == JournalReader::Next::FRAME) {
            lasts.push_back(frame.last);
        }
        return next;
    };

    std::vector<std::int64_t> whole;
    ASSERT_EQ(read_all(-1, whole), JournalReader::Next::NOT_YET);
    ASSERT_FALSE(whole.empty());
    EXPECT_TRUE(std::ranges::is_sorted(whole));
    ASSERT_GE(whole.size(), 3U);
    const std::optional<std::int64_t> second_begins = journal_first_record(store, 0, partitions[1]);
    ASSERT_TRUE(second_begins.has_value());
    const auto past_first =
        std::ranges::find_if(whole, [&](std::int64_t last) { return last >= *second_begins; });
    ASSERT_NE(past_first, whole.end());
    const auto at = static_cast<std::size_t>(past_first - whole.begin());
    ASSERT_LT(at + 1, whole.size()) << "no frame after the second partition's first";
    const std::int64_t middle = whole[at];
    std::vector<std::int64_t> from_middle;
    ASSERT_EQ(read_all(middle, from_middle), JournalReader::Next::NOT_YET);
    EXPECT_LT(from_middle.size(), whole.size());
    const auto begins = std::ranges::find(whole, from_middle.front());
    ASSERT_NE(begins, whole.end());
    EXPECT_TRUE(std::ranges::equal(from_middle, std::ranges::subrange(begins, whole.end())));
    EXPECT_LE(from_middle.front(), whole[at + 1]) << "the frame that holds middle + 1 is not read";
    for (std::size_t k = 1; k < partitions.size(); ++k) {
        const std::optional<std::int64_t> begins_at = journal_first_record(store, 0, partitions[k]);
        ASSERT_TRUE(begins_at.has_value()) << k;
        std::vector<std::int64_t> lasts;
        static_cast<void>(read_all(*begins_at - 2, lasts));
        ASSERT_FALSE(lasts.empty()) << k;
        EXPECT_LT(lasts.front(), *begins_at) << "partition " << k << " read, not the one before";
    }

    const std::filesystem::path first = store.journal_path(0, partitions.front());
    {
        std::fstream file{first, std::ios::in | std::ios::out | std::ios::binary};
        file.seekg(-1, std::ios::end);
        const int last = file.get();
        file.seekp(-1, std::ios::end);
        file.put(static_cast<char>(last ^ 0x5A));
    }
    std::vector<std::int64_t> unwritten;
    ASSERT_EQ(read_all(-1, unwritten), JournalReader::Next::NOT_YET);
    EXPECT_EQ(unwritten.size(), whole.size() - 1);
    EXPECT_EQ(unwritten.back(), whole.back());

    std::filesystem::resize_file(first, std::filesystem::file_size(first) - 5);
    std::vector<std::int64_t> torn;
    ASSERT_EQ(read_all(-1, torn), JournalReader::Next::NOT_YET);
    EXPECT_EQ(torn.size(), whole.size() - 1);
    EXPECT_EQ(torn.back(), whole.back());

    {
        JournalReader reader{store, 0};
        ASSERT_TRUE(reader.seek(-1));
        JournalReader::Frame frame;
        ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME);
        const std::vector<std::byte> a_frame(frame.bytes.begin(), frame.bytes.end());
        store.set_max_journal_file_size(std::size_t{1} << 30);
        ASSERT_TRUE(store.append_journal(a_frame));
        ASSERT_TRUE(store.append_journal(a_frame));
    }
    std::optional<std::filesystem::path> several;
    for (std::size_t k = 1; k < partitions.size() && !several.has_value(); ++k) {
        const std::filesystem::path path = store.journal_path(0, partitions[k]);
        std::ifstream file{path, std::ios::binary};
        std::array<unsigned char, 8> head{};
        file.read(reinterpret_cast<char*>(head.data()), static_cast<std::streamsize>(head.size()));
        // The frame's length, big-endian, after the tag.
        const std::uint64_t length = std::uint64_t{head[4]} << 24U | std::uint64_t{head[5]} << 16U
                                     | std::uint64_t{head[6]} << 8U | std::uint64_t{head[7]};
        if (file && kFrameHeaderBytes + length < std::filesystem::file_size(path)) {
            several = path;
        }
    }
    ASSERT_TRUE(several.has_value()) << "no partition past the first holds two frames";
    {
        std::fstream file{*several, std::ios::in | std::ios::out | std::ios::binary};
        file.seekp(static_cast<std::streamoff>(kFrameHeaderBytes + 2));
        file.put('\x7F');
    }
    std::vector<std::int64_t> damaged;
    EXPECT_EQ(read_all(-1, damaged), JournalReader::Next::DAMAGED);
}

TEST(JournalReader, AHeaderThatIsNotOneWhereTheStoreHasWrittenIsDamage) {
    oeme::test::TempFolder folder{"journal_reader_header"};
    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 3'000, 141));
    const std::vector<std::int32_t> partitions = store.journal_partitions(0);
    ASSERT_GE(partitions.size(), 2U);
    const std::optional<SnapshotStorage::JournalPosition> position = store.journal_position_now();
    ASSERT_TRUE(position.has_value());
    ASSERT_EQ(position->partition, partitions.back()) << "the store writes the last partition";
    ASSERT_GT(position->written, kFrameHeaderBytes);
    {
        std::fstream file{store.journal_path(0, partitions.back()),
                          std::ios::in | std::ios::out | std::ios::binary};
        for (std::size_t i = 0; i < kFrameHeaderBytes; ++i) {
            file.put('\x7F');
        }
    }
    const auto read_all = [](SnapshotStorage& from) {
        JournalReader reader{from, 0};
        EXPECT_TRUE(reader.seek(-1));
        JournalReader::Frame frame;
        JournalReader::Next next = JournalReader::Next::FRAME;
        while ((next = reader.next(frame)) == JournalReader::Next::FRAME) {
        }
        return next;
    };
    EXPECT_EQ(read_all(store), JournalReader::Next::DAMAGED);

    FileSnapshotStorage next_life{folder.path(), "standby"};
    EXPECT_EQ(read_all(next_life), JournalReader::Next::NOT_YET);

    std::size_t two_frames = 0;
    std::vector<std::byte> a_frame;
    {
        JournalReader reader{store, 0};
        ASSERT_TRUE(reader.seek(-1));
        JournalReader::Frame frame;
        for (int i = 0; i < 2; ++i) {
            ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME);
            two_frames += frame.bytes.size();
            a_frame.assign(frame.bytes.begin(), frame.bytes.end());
        }
    }
    store.set_max_journal_file_size(std::size_t{1} << 30);
    for (int i = 0; i < 1'000 && store.journal_position_now()->written < two_frames; ++i) {
        ASSERT_TRUE(store.append_journal(a_frame));
    }
    const std::filesystem::path first = store.journal_path(0, partitions.front());
    ASSERT_GE(std::filesystem::file_size(first), two_frames)
        << "the first partition holds two frames";
    std::filesystem::resize_file(first, two_frames);
    {
        std::fstream file{first, std::ios::in | std::ios::out | std::ios::binary};
        file.seekg(-1, std::ios::end);
        const int last = file.get();
        file.seekp(-1, std::ios::end);
        file.put(static_cast<char>(last ^ 0x5A));
    }
    ASSERT_GE(store.journal_position_now()->written, two_frames);
    JournalReader reader{store, 0};
    ASSERT_TRUE(reader.seek(-1));
    JournalReader::Frame frame;
    ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME);
    EXPECT_EQ(reader.next(frame), JournalReader::Next::FRAME)
        << "the torn tail of the first partition was taken for damage";
}

class HookedJournal final : public SnapshotStorage {
public:
    explicit HookedJournal(SnapshotStorage& inner) : inner_{&inner} {}

    void hold() {
        const std::lock_guard lock{mutex_};
        held_ = true;
    }
    void release() {
        {
            const std::lock_guard lock{mutex_};
            held_ = false;
        }
        released_.notify_all();
    }
    std::function<void()> before_listing;
    std::atomic<bool> fail_listing{false};

    [[nodiscard]] bool store(std::int64_t snapshot_id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        return inner_->store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return inner_->load(snapshot_id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t snapshot_id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return inner_->exists(snapshot_id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t snapshot_id) override {
        return inner_->start_journal(snapshot_id);
    }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        wait_while_held();
        return inner_->append_journal(block);
    }
    [[nodiscard]] bool append_journal_unsynced(std::span<const std::byte> block) override {
        wait_while_held();
        return inner_->append_journal_unsynced(block);
    }
    [[nodiscard]] bool sync_journal() override { return inner_->sync_journal(); }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) override {
        return inner_->read_journal(snapshot_id);
    }
    [[nodiscard]] std::optional<std::vector<std::vector<std::byte>>> read_journal_parts(
        std::int64_t snapshot_id) override {
        return inner_->read_journal_parts(snapshot_id);
    }
    [[nodiscard]] bool discard_journal(std::int64_t snapshot_id) override {
        return inner_->discard_journal(snapshot_id);
    }
    [[nodiscard]] std::vector<std::int32_t> journal_partitions(std::int64_t base) override {
        if (before_listing) {
            const std::function<void()> once = std::move(before_listing);
            before_listing = nullptr;
            once();
        }
        if (fail_listing.load()) {
            throw JournalUnreadable{std::make_error_code(std::errc::too_many_files_open),
                                    "listing the journal"};
        }
        return inner_->journal_partitions(base);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal_partition(
        std::int64_t base,
        std::int32_t partition) override {
        return inner_->read_journal_partition(base, partition);
    }
    [[nodiscard]] std::vector<std::int64_t> snapshot_ids(SnapshotModule module,
                                                         std::int32_t instance) override {
        return inner_->snapshot_ids(module, instance);
    }
    [[nodiscard]] std::optional<std::size_t> read_journal_at(std::int64_t base,
                                                             std::int32_t partition,
                                                             std::size_t offset,
                                                             std::span<std::byte> into) override {
        return inner_->read_journal_at(base, partition, offset, into);
    }
    [[nodiscard]] std::optional<std::int64_t> journal_base_now() override {
        return inner_->journal_base_now();
    }
    [[nodiscard]] std::optional<JournalPosition> journal_position_now() override {
        return inner_->journal_position_now();
    }

private:
    void wait_while_held() {
        std::unique_lock lock{mutex_};
        released_.wait(lock, [this] { return !held_; });
    }

    SnapshotStorage* inner_;
    std::mutex mutex_;
    std::condition_variable released_;
    bool held_ = false;
};

TEST(CatchUp, AStandbyIsNotHandedToTheCopyBeforeTheJournalHoldsWhatTheCopyLetGo) {
    // The copy may let a block go before the flusher writes it: a catch-up at the end then waits.
    MemoryEndpoint endpoint;
    MemorySnapshotStorage memory;
    HookedJournal journal{memory};
    // A loss timeout no wait below reaches: a standby slow under load is not let go.
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 60s);
    auto first_core = make_standby_core(Shape{});
    StandbyReplica first{*first_core, nullptr, StandbyReplica::Config{}};
    first.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    journal.hold();
    const std::int64_t last = send_all(*primary, feed, trading_stream(41, 60, 1'000));
    wait_until([&] { return primary->stage_positions().replicated >= last; });
    ASSERT_GE(primary->stage_positions().replicated, last);
    first.stop();
    wait_until([&] { return !primary->replicator()->connected(); });

    auto second_core = make_standby_core(Shape{});
    StandbyReplica second{*second_core, nullptr, StandbyReplica::Config{}};
    second.start(endpoint.connect());
    std::this_thread::sleep_for(200ms);
    EXPECT_FALSE(primary->replicator()->connected())
        << "handed to the copy while the journal was short of what it let go";
    journal.release();
    wait_until([&] { return primary->replicator()->connected(); });
    ASSERT_TRUE(primary->replicator()->connected());
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value());
    EXPECT_TRUE(*agreed) << "the standby missed what the disk had not yet been given";
    primary->stop();
    second.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(second.failed()) << second.failure();
}

TEST(JournalReader, APartitionFinishedAsTheNextBeganIsReadToItsEnd) {
    oeme::test::TempFolder folder{"journal_reader_finished"};
    std::vector<std::vector<std::byte>> frames;
    std::vector<std::int64_t> lasts;
    {
        FileSnapshotStorage run{folder.path() / "run", "standby"};
        static_cast<void>(run_with_snapshots(run, Shape{1, 1}, 400, 142));
        JournalReader reader{run, 0};
        ASSERT_TRUE(reader.seek(-1));
        JournalReader::Frame frame;
        while (reader.next(frame) == JournalReader::Next::FRAME && frames.size() < 4) {
            frames.emplace_back(frame.bytes.begin(), frame.bytes.end());
            lasts.push_back(frame.last);
        }
    }
    ASSERT_EQ(frames.size(), 4U);
    FileSnapshotStorage copy{folder.path() / "copy", "standby"};
    ASSERT_TRUE(copy.start_journal(0));
    ASSERT_TRUE(copy.append_journal(frames[0]));
    ASSERT_TRUE(copy.append_journal(frames[1]));
    HookedJournal store{copy};
    JournalReader reader{store, 0};
    ASSERT_TRUE(reader.seek(-1));
    JournalReader::Frame frame;
    ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME);
    ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME);
    ASSERT_EQ(frame.last, lasts[1]);

    store.before_listing = [&copy, &frames] {
        ASSERT_TRUE(copy.append_journal(frames[2]));
        copy.set_max_journal_file_size(1);
        ASSERT_TRUE(copy.append_journal(frames[3]));
        ASSERT_EQ(copy.journal_partitions(0).size(), 2U);
    };
    std::vector<std::int64_t> read;
    while (reader.next(frame) == JournalReader::Next::FRAME) {
        read.push_back(frame.last);
    }
    EXPECT_EQ(read, (std::vector<std::int64_t>{lasts[2], lasts[3]}))
        << "the first partition's last frame was passed over";
}

TEST(JournalReader, AListingThatFailsIsNotTheEndOfTheJournal) {
    MemorySnapshotStorage memory;
    HookedJournal store{memory};
    MemoryEndpoint endpoint;
    auto primary = make_primary(store, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    primary->stop();

    JournalReader reader{store, 0};
    ASSERT_TRUE(reader.seek(-1));
    JournalReader::Frame frame;
    ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME);
    store.fail_listing.store(true);
    JournalReader::Next next = JournalReader::Next::FRAME;
    while ((next = reader.next(frame)) == JournalReader::Next::FRAME) {
    }
    EXPECT_EQ(next, JournalReader::Next::DAMAGED) << "a listing that failed was taken for the end";
}

TEST(JournalReader, ASeekReadsOnePartitionAStepAndFewOfThem) {
    oeme::test::TempFolder folder{"journal_seek"};
    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(4 * 1024);
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 3'000, 141));
    const std::vector<std::int32_t> partitions = store.journal_partitions(0);
    ASSERT_GE(partitions.size(), 6U);
    std::vector<std::int64_t> firsts;
    for (const std::int32_t partition : partitions) {
        const std::optional<std::int64_t> first = journal_first_record(store, 0, partition);
        ASSERT_TRUE(first.has_value());
        firsts.push_back(*first);
    }
    std::vector<std::int64_t> whole;
    {
        JournalReader reader{store, 0};
        ASSERT_TRUE(reader.seek(-1));
        JournalReader::Frame frame;
        while (reader.next(frame) == JournalReader::Next::FRAME) {
            whole.push_back(frame.last);
        }
    }
    const int most = std::bit_width(partitions.size());
    for (std::size_t k = 0; k < partitions.size(); ++k) {
        for (const std::int64_t held : {firsts[k] - 2, firsts[k] - 1, firsts[k], firsts[k] + 1}) {
            std::optional<std::size_t> expected;
            for (std::size_t i = 0; i < firsts.size(); ++i) {
                if (firsts[i] <= held + 1) {
                    expected = i;
                }
            }
            JournalReader reader{store, 0};
            int steps = 0;
            JournalReader::Seek step = reader.begin_seek(held);
            while (step == JournalReader::Seek::MORE) {
                step = reader.seek_step();
                ++steps;
                ASSERT_LE(steps, most) << held;
            }
            if (!expected.has_value()) {
                EXPECT_EQ(step, JournalReader::Seek::NONE) << held;
                continue;
            }
            ASSERT_EQ(step, JournalReader::Seek::FOUND) << held;
            JournalReader::Frame frame;
            ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME) << held;
            const auto opens = std::ranges::find_if(
                whole, [&](std::int64_t last) { return last >= firsts[*expected]; });
            ASSERT_NE(opens, whole.end());
            EXPECT_EQ(frame.last, *opens)
                << "held " << held << ": not partition " << *expected << "'s first frame";
        }
    }

    {
        JournalReader strict{store, 0};
        EXPECT_FALSE(strict.seek(firsts.front() - 2));
        JournalReader primary{store, 0};
        primary.base_zero_begins_run();
        ASSERT_TRUE(primary.seek(firsts.front() - 2));
        JournalReader::Frame frame;
        ASSERT_EQ(primary.next(frame), JournalReader::Next::FRAME);
        EXPECT_EQ(frame.last, whole.front());
    }

    std::ofstream{store.journal_path(0, partitions.back() + 1)}.close();
    ASSERT_EQ(store.journal_partitions(0).size(), partitions.size() + 1);
    JournalReader reader{store, 0};
    ASSERT_TRUE(reader.seek(firsts.back() + 1));
    JournalReader::Frame frame;
    ASSERT_EQ(reader.next(frame), JournalReader::Next::FRAME)
        << "placed in the partition with nothing in it";
    const auto opens =
        std::ranges::find_if(whole, [&](std::int64_t last) { return last >= firsts.back(); });
    EXPECT_EQ(frame.last, *opens);
}

TEST(CatchUp, JournalBasesListABaseWhoseSnapshotIsNotWhole) {
    MemorySnapshotStorage store;
    const std::vector<std::byte> block(8, std::byte{1});
    ASSERT_TRUE(store.start_journal(0));
    ASSERT_TRUE(store.append_journal(block));
    ASSERT_TRUE(store.start_journal(7));
    ASSERT_TRUE(store.append_journal(block));
    ASSERT_TRUE(store.store(7, 1, 1, SnapshotModule::RISK_ENGINE, 0, block));
    ASSERT_TRUE(store.start_journal(8));
    ASSERT_TRUE(store.append_journal(block));
    ASSERT_TRUE(store.store(8, 2, 2, SnapshotModule::DESCRIPTOR, 0, block));
    ASSERT_TRUE(store.store(6, 3, 3, SnapshotModule::DESCRIPTOR, 0, block));
    ASSERT_TRUE(store.start_journal(9));
    EXPECT_EQ(journal_bases(store), (std::vector<std::int64_t>{0, 7, 8}));

    oeme::test::TempFolder folder{"bases-not-whole"};
    FileSnapshotStorage files{folder.path(), "exch"};
    for (const std::int64_t base : {0, 3, 4}) {
        ASSERT_TRUE(files.start_journal(base));
        ASSERT_TRUE(files.append_journal(block));
    }
    ASSERT_TRUE(files.store(4, 1, 1, SnapshotModule::DESCRIPTOR, 0, block));
    EXPECT_EQ(journal_bases(files), (std::vector<std::int64_t>{0, 3, 4}));
}

TEST(CatchUp, ACatchUpAcrossABaseWhoseSnapshotIsNotWholeSendsItsFrames) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary =
        make_primary(primary_journal, endpoint, Shape{2, 2}, 384 * 1024, 65'536, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(150, 10'000, 1'000))));
    ASSERT_EQ(primary->snapshot(7, 1'700'000'100'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(151, 10'000, 300'000))));
    ASSERT_EQ(primary->snapshot(8, 1'700'000'200'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(152, 10'000, 600'000))));
    ASSERT_GT(primary->replicator()->counters().evicted, 0U) << "the retained copy let nothing go";
    ASSERT_TRUE(primary_journal.drop_snapshot(7));
    ASSERT_FALSE(primary_journal.exists(7, SnapshotModule::DESCRIPTOR, 0));
    ASSERT_EQ(journal_bases(primary_journal), (std::vector<std::int64_t>{0, 7, 8}));

    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    wait_until([&] { return primary->replica_connected(); });
    ASSERT_TRUE(primary->replica_connected()) << "refused, or never brought up to date";
    EXPECT_EQ(primary->replicator()->counters().refused, 0U);
    EXPECT_GT(primary->replicator()->counters().from_journal, 0U);
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(153, 2'000, 900'000))));
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes)
        << "the frames journaled in base 7 were stepped over";
}

} // namespace
} // namespace oeme::core
