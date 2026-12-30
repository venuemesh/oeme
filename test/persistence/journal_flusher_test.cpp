// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/journal_flusher.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/disruptor/sequencer.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/stream_feed.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <system_error>
#include <vector>

namespace oeme::core {
namespace {

class RecordingStorage final : public SnapshotStorage {
public:
    [[nodiscard]] bool store(std::int64_t,
                             std::int64_t,
                             std::int64_t,
                             SnapshotModule,
                             std::int32_t,
                             std::span<const std::byte>) override {
        return true;
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t,
                                                             SnapshotModule,
                                                             std::int32_t) override {
        return std::nullopt;
    }
    [[nodiscard]] bool exists(std::int64_t, SnapshotModule, std::int32_t) override { return false; }
    [[nodiscard]] bool start_journal(std::int64_t) override { return true; }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return append_journal_unsynced(block) && sync_journal();
    }
    [[nodiscard]] bool append_journal_unsynced(std::span<const std::byte> block) override {
        if (write_delay_.count() != 0) {
            std::this_thread::sleep_for(write_delay_);
        }
        std::lock_guard lock{mutex_};
        if (fail_writes_) {
            return false;
        }
        written_.emplace_back(block.begin(), block.end());
        return true;
    }
    [[nodiscard]] bool sync_journal() override {
        // Like `fdatasync`: covers the blocks written before the call, not those written meanwhile.
        std::size_t covered = 0;
        {
            std::lock_guard lock{mutex_};
            covered = written_.size();
        }
        if (sync_delay_.count() != 0) {
            std::this_thread::sleep_for(sync_delay_);
        }
        {
            std::unique_lock lock{hold_mutex_};
            ++syncing_;
            held_.notify_all();
            held_.wait(lock, [this] { return !holding_; });
            --syncing_;
        }
        std::lock_guard lock{mutex_};
        if (fail_syncs_) {
            return false;
        }
        if (synced_ < covered) {
            ++syncs_;
            synced_ = covered;
        }
        return true;
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t) override {
        return std::nullopt;
    }
    [[nodiscard]] bool discard_journal(std::int64_t) override { return true; }
    [[nodiscard]] std::error_code journal_error() const override {
        std::lock_guard lock{mutex_};
        return fail_writes_ || fail_syncs_ ? std::make_error_code(std::errc::no_space_on_device)
                                           : std::error_code{};
    }

    void slow_syncs(std::chrono::microseconds delay) { sync_delay_ = delay; }
    void slow_writes(std::chrono::microseconds delay) { write_delay_ = delay; }
    void hold_syncs() {
        std::lock_guard lock{hold_mutex_};
        holding_ = true;
    }
    void release_syncs() {
        std::lock_guard lock{hold_mutex_};
        holding_ = false;
        held_.notify_all();
    }
    [[nodiscard]] bool await_sync(std::chrono::milliseconds wait) {
        std::unique_lock lock{hold_mutex_};
        return held_.wait_for(lock, wait, [this] { return syncing_ != 0; });
    }
    void fail_writes() {
        std::lock_guard lock{mutex_};
        fail_writes_ = true;
    }
    void fail_syncs() {
        std::lock_guard lock{mutex_};
        fail_syncs_ = true;
    }

    [[nodiscard]] std::size_t written() const {
        std::lock_guard lock{mutex_};
        return written_.size();
    }
    [[nodiscard]] std::size_t synced() const {
        std::lock_guard lock{mutex_};
        return synced_;
    }
    [[nodiscard]] std::size_t syncs() const {
        std::lock_guard lock{mutex_};
        return syncs_;
    }
    [[nodiscard]] std::vector<std::byte> block(std::size_t i) const {
        std::lock_guard lock{mutex_};
        return written_.at(i);
    }

    [[nodiscard]] std::size_t synced_commands() const {
        std::lock_guard lock{mutex_};
        std::size_t count = 0;
        for (std::size_t i = 0; i < synced_; ++i) {
            const JournalEnd end = ::oeme::core::read_journal(
                written_[i], [&count](const OrderCommand&, std::int64_t) { ++count; });
            EXPECT_EQ(end, JournalEnd::CLEAN);
        }
        return count;
    }

private:
    mutable std::mutex mutex_;
    std::vector<std::vector<std::byte>> written_;
    std::size_t synced_ = 0;
    std::size_t syncs_ = 0;
    bool fail_writes_ = false;
    bool fail_syncs_ = false;
    std::chrono::microseconds sync_delay_{0};
    std::chrono::microseconds write_delay_{0};
    std::mutex hold_mutex_;
    std::condition_variable held_;
    bool holding_ = false;
    int syncing_ = 0;
};

std::vector<std::byte> bytes_of(std::size_t size, std::uint8_t fill) {
    return std::vector<std::byte>(size, static_cast<std::byte>(fill));
}

struct Fixture {
    explicit Fixture(std::size_t compressors = 0, std::chrono::nanoseconds linger = {})
        : flusher{
              std::make_unique<JournalFlusher>(&storage,
                                               sequencer,
                                               JournalFlusher::Config{.slots = 8,
                                                                      .record_bytes = 4'096,
                                                                      .compressors = compressors,
                                                                      .compress_threshold = 256,
                                                                      .linger = linger})} {}
    RecordingStorage recording;
    SnapshotStorage* storage = &recording;
    MultiProducerSequencer sequencer{256};
    std::unique_ptr<JournalFlusher> flusher;
};

std::vector<std::byte> records_of(std::size_t size, std::uint32_t seed, bool compressible) {
    std::vector<std::byte> out(size);
    std::uint32_t state = seed * 2'654'435'761U + 1U;
    for (std::size_t i = 0; i < size; ++i) {
        state = state * 1'664'525U + 1'013'904'223U;
        out[i] = static_cast<std::byte>(compressible ? (i % 7) * 3 : (state >> 24));
    }
    return out;
}

bool wait_for_durable(JournalFlusher& flusher, std::int64_t sequence) {
    for (int i = 0; i < 5'000; ++i) {
        if (flusher.durable().get() >= sequence) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    return false;
}

TEST(JournalFlusher, BlocksAreWrittenInOrderAndDurableFollows) {
    Fixture f;
    f.flusher->start();
    for (std::uint8_t i = 0; i < 20; ++i) {
        ASSERT_TRUE(f.flusher->submit(bytes_of(100 + i, i), i * 10));
    }
    ASSERT_TRUE(wait_for_durable(*f.flusher, 190));
    f.flusher->stop();
    ASSERT_EQ(f.recording.written(), 20U);
    for (std::uint8_t i = 0; i < 20; ++i) {
        EXPECT_EQ(f.recording.block(i), bytes_of(100 + i, i)) << int{i};
    }
    EXPECT_EQ(f.recording.synced(), 20U);
}

TEST(JournalFlusher, DurableDoesNotPassWhatIsSynced) {
    Fixture f;
    f.recording.slow_syncs(std::chrono::microseconds{2'000});
    f.flusher->start();
    std::atomic<bool> done{false};
    std::thread watcher{[&] {
        while (!done.load()) {
            // Durable is read first: synced only grows, so the check cannot pass falsely.
            const std::int64_t durable = f.flusher->durable().get();
            const std::size_t synced = f.recording.synced();
            EXPECT_LE(durable + 1, static_cast<std::int64_t>(synced)) << "answered before synced";
        }
    }};
    for (std::int64_t i = 0; i < 60; ++i) {
        ASSERT_TRUE(f.flusher->submit(bytes_of(64, 1), i));
    }
    ASSERT_TRUE(wait_for_durable(*f.flusher, 59));
    done.store(true);
    watcher.join();
    f.flusher->stop();
}

TEST(JournalFlusherCompressors, TheFramesAreTheSealersAndInTheOrderHandedOver) {
    Fixture f{3};
    ASSERT_TRUE(f.flusher->compresses());
    f.flusher->start();
    BlockSealer sealer{256};
    std::vector<std::vector<std::byte>> expected;
    for (std::uint32_t i = 0; i < 300; ++i) {
        const std::size_t size = (i * 977U) % 4'000U;
        const std::vector<std::byte> records = records_of(size, i, i % 3 != 0);
        std::vector<std::byte> frame(BlockSealer::frame_capacity(size));
        const std::size_t length = size == 0 ? 0 : sealer.seal(records, frame.data(), frame.size());
        frame.resize(length);
        expected.push_back(std::move(frame));
        ASSERT_TRUE(f.flusher->submit_records(records, i));
    }
    ASSERT_TRUE(wait_for_durable(*f.flusher, 299));
    f.flusher->stop();
    std::size_t at = 0;
    for (std::size_t i = 0; i < expected.size(); ++i) {
        if (expected[i].empty()) {
            continue;
        }
        ASSERT_LT(at, f.recording.written());
        EXPECT_EQ(f.recording.block(at), expected[i]) << "block " << i;
        ++at;
    }
    EXPECT_EQ(at, f.recording.written());
}

TEST(JournalFlusherCompressors, BlocksThatLingerTogetherAreOneFrame) {
    Fixture f{2, std::chrono::milliseconds{200}};
    f.recording.hold_syncs();
    f.flusher->start();
    std::vector<std::byte> all;
    for (std::uint32_t i = 0; i < 6; ++i) {
        const std::vector<std::byte> records = records_of(100, i, true);
        all.insert(all.end(), records.begin(), records.end());
        ASSERT_TRUE(f.flusher->submit_records(records, 10 + i));
    }
    ASSERT_TRUE(f.recording.await_sync(std::chrono::seconds{5}));
    EXPECT_EQ(f.recording.written(), 1U) << "six blocks that lingered together were not one frame";
    EXPECT_LT(f.flusher->durable().get(), 10) << "durable before the frame's sync returned";
    f.recording.release_syncs();
    ASSERT_TRUE(wait_for_durable(*f.flusher, 15));
    f.flusher->stop();

    BlockSealer sealer{256};
    std::vector<std::byte> frame(BlockSealer::frame_capacity(all.size()));
    frame.resize(sealer.seal(all, frame.data(), frame.size()));
    ASSERT_EQ(f.recording.written(), 1U);
    EXPECT_EQ(f.recording.block(0), frame);
}

TEST(JournalFlusherCompressors, ALingerDoesNotHoldAStageWaitingForRoom) {
    Fixture f{2, std::chrono::seconds{30}};
    f.flusher->start();
    const auto began = std::chrono::steady_clock::now();
    for (std::uint32_t i = 0; i < 40; ++i) {
        ASSERT_TRUE(f.flusher->submit_records(records_of(100, i, true), i));
    }
    const auto handed = std::chrono::steady_clock::now();
    EXPECT_LT(handed - began, std::chrono::seconds{10})
        << "the stage waited for a linger to run out";
    f.flusher->stop();
    EXPECT_EQ(f.flusher->durable().get(), 39);
}

TEST(JournalFlusherCompressors, AFollowerSeesTheMergedBlocksAsNothing) {
    Fixture f{1, std::chrono::milliseconds{200}};
    f.flusher->start();
    for (std::uint32_t i = 0; i < 5; ++i) {
        ASSERT_TRUE(f.flusher->submit_records(records_of(100, i, true), 30 + i));
    }
    std::uint64_t end = 0;
    for (int i = 0; i < 5'000 && end < 5; ++i) {
        end = f.flusher->finished(0);
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    ASSERT_EQ(end, 5U);
    for (std::uint64_t at = 0; at < 4; ++at) {
        EXPECT_EQ(f.flusher->block(at).sequence, JournalFlusher::kMerged) << at;
        EXPECT_TRUE(f.flusher->block(at).frame.empty()) << at;
    }
    EXPECT_EQ(f.flusher->block(4).sequence, 34);
    EXPECT_FALSE(f.flusher->block(4).frame.empty());
    f.flusher->stop();
}

TEST(JournalFlusherCompressors, DurableDoesNotPassWhatIsSynced) {
    Fixture f{2};
    f.recording.slow_syncs(std::chrono::microseconds{1'000});
    f.flusher->start();
    std::atomic<bool> done{false};
    std::thread watcher{[&] {
        while (!done.load()) {
            const std::int64_t durable = f.flusher->durable().get();
            const std::size_t synced = f.recording.synced();
            EXPECT_LE(durable + 1, static_cast<std::int64_t>(synced)) << "answered before synced";
        }
    }};
    for (std::int64_t i = 0; i < 80; ++i) {
        ASSERT_TRUE(
            f.flusher->submit_records(records_of(500, static_cast<std::uint32_t>(i), true), i));
    }
    ASSERT_TRUE(wait_for_durable(*f.flusher, 79));
    done.store(true);
    watcher.join();
    f.flusher->stop();
}

TEST(JournalFlusherCompressors, AnEmptyRunMovesDurableAndWritesNothing) {
    Fixture f{2};
    f.flusher->start();
    ASSERT_TRUE(f.flusher->submit_records({}, 7));
    ASSERT_TRUE(wait_for_durable(*f.flusher, 7));
    f.flusher->stop();
    EXPECT_EQ(f.recording.written(), 0U);
}

TEST(JournalFlusherCompressors, ARunLargerThanASlotIsKept) {
    for (const bool compressible : {true, false}) {
        Fixture f{2};
        f.flusher->start();
        const std::vector<std::byte> big = records_of(20'000, 5, compressible);
        ASSERT_TRUE(f.flusher->submit_records(big, 0));
        ASSERT_TRUE(wait_for_durable(*f.flusher, 0));
        f.flusher->stop();
        std::vector<std::byte> frame(BlockSealer::frame_capacity(big.size()));
        BlockSealer sealer{256};
        frame.resize(sealer.seal(big, frame.data(), frame.size()));
        EXPECT_EQ(f.recording.block(0), frame)
            << (compressible ? "compressible" : "incompressible");
    }
}

TEST(JournalFlusherCompressors, StopSealsWritesAndSyncsWhatWasHandedOver) {
    Fixture f{3};
    f.recording.slow_syncs(std::chrono::microseconds{500});
    f.flusher->start();
    for (std::int64_t i = 0; i < 30; ++i) {
        ASSERT_TRUE(
            f.flusher->submit_records(records_of(700, static_cast<std::uint32_t>(i), true), i));
    }
    f.flusher->stop();
    EXPECT_EQ(f.recording.synced(), 30U);
    EXPECT_EQ(f.flusher->durable().get(), 29);
}

TEST(JournalFlusherCompressors, StopRightAfterTheHandOverLosesNoBlock) {
    for (int round = 0; round < 300; ++round) {
        Fixture f{3};
        f.flusher->start();
        for (std::int64_t i = 0; i < 8; ++i) {
            ASSERT_TRUE(f.flusher->submit_records(
                records_of(4'000, static_cast<std::uint32_t>(i), false), i));
        }
        f.flusher->stop();
        ASSERT_EQ(f.recording.synced(), 8U) << "round " << round;
        ASSERT_EQ(f.flusher->durable().get(), 7) << "round " << round;
    }
}

TEST(JournalFlusherCompressors, AFailedDiskIsTheSameFailure) {
    Fixture f{2};
    f.recording.fail_writes();
    f.flusher->start();
    bool refused = false;
    for (std::int64_t i = 0; i < 200 && !refused; ++i) {
        refused =
            !f.flusher->submit_records(records_of(500, static_cast<std::uint32_t>(i), true), i);
        std::this_thread::sleep_for(std::chrono::microseconds{100});
    }
    EXPECT_TRUE(refused);
    EXPECT_TRUE(f.flusher->failed());
    EXPECT_TRUE(f.sequencer.halted());
    f.flusher->stop();
}

TEST(JournalFlusher, WhileOneSyncRunsTheNextCoversWhatArrived) {
    Fixture f;
    f.recording.slow_syncs(std::chrono::microseconds{3'000});
    f.flusher->start();
    for (std::int64_t i = 0; i < 40; ++i) {
        ASSERT_TRUE(f.flusher->submit(bytes_of(64, 2), i));
    }
    ASSERT_TRUE(wait_for_durable(*f.flusher, 39));
    f.flusher->stop();
    EXPECT_EQ(f.flusher->blocks(), 40U);
    EXPECT_LT(f.flusher->syncs(), 40U) << "a sync for every block is not a group";
    EXPECT_LE(f.recording.syncs(), f.flusher->syncs());
}

TEST(JournalFlusher, ASyncUnderWayHoldsNeitherTheSlotsNorTheWrites) {
    for (const std::size_t compressors : {std::size_t{0}, std::size_t{2}}) {
        SCOPED_TRACE(compressors);
        Fixture f{compressors};
        f.recording.hold_syncs();
        f.flusher->start();
        const auto hand_over = [&](std::int64_t i) {
            return compressors == 0 ? f.flusher->submit(bytes_of(64, 8), i)
                                    : f.flusher->submit_records(
                                          records_of(64, static_cast<std::uint32_t>(i), false), i);
        };
        ASSERT_TRUE(hand_over(0));
        ASSERT_TRUE(f.recording.await_sync(std::chrono::seconds{5}))
            << "the first block was never synced";

        std::atomic<std::int64_t> handed{0};
        std::thread stage{[&] {
            for (std::int64_t i = 1; i <= 24; ++i) {
                if (!hand_over(i)) {
                    return;
                }
                handed.store(i);
            }
        }};
        for (int i = 0; i < 5'000 && (handed.load() < 24 || f.recording.written() < 25); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        EXPECT_EQ(handed.load(), 24) << "the stage waited for room while a sync was held";
        EXPECT_EQ(f.recording.written(), 25U)
            << "the flusher stopped writing while a sync was held";
        EXPECT_LT(f.flusher->durable().get(), 0) << "durable passed a sync that has not returned";

        f.recording.release_syncs();
        stage.join();
        ASSERT_TRUE(wait_for_durable(*f.flusher, 24));
        EXPECT_EQ(f.recording.synced(), 25U);
        f.flusher->stop();
    }
}

TEST(JournalFlusher, AnEmptyBlockMovesDurableAndWritesNothing) {
    Fixture f;
    f.flusher->start();
    ASSERT_TRUE(f.flusher->submit({}, 41));
    ASSERT_TRUE(wait_for_durable(*f.flusher, 41));
    f.flusher->stop();
    EXPECT_EQ(f.recording.written(), 0U);
}

TEST(JournalFlusher, ABlockLargerThanASlotIsKept) {
    Fixture f;
    f.flusher->start();
    ASSERT_TRUE(f.flusher->submit(bytes_of(5'000, 9), 0));
    ASSERT_TRUE(wait_for_durable(*f.flusher, 0));
    f.flusher->stop();
    EXPECT_EQ(f.recording.block(0), bytes_of(5'000, 9));
}

TEST(JournalFlusher, DrainReturnsOnceEverythingIsDurable) {
    Fixture f;
    f.recording.slow_syncs(std::chrono::microseconds{500});
    f.flusher->start();
    for (std::int64_t i = 0; i < 30; ++i) {
        ASSERT_TRUE(f.flusher->submit(bytes_of(32, 3), i));
    }
    ASSERT_TRUE(f.flusher->drain());
    EXPECT_EQ(f.flusher->durable().get(), 29);
    EXPECT_EQ(f.recording.synced(), 30U);
    f.flusher->stop();
}

TEST(JournalFlusher, StopWritesAndSyncsWhatWasHandedOver) {
    Fixture f;
    f.recording.slow_syncs(std::chrono::microseconds{500});
    f.flusher->start();
    for (std::int64_t i = 0; i < 12; ++i) {
        ASSERT_TRUE(f.flusher->submit(bytes_of(32, 4), i));
    }
    f.flusher->stop();
    EXPECT_EQ(f.recording.synced(), 12U);
    EXPECT_EQ(f.flusher->durable().get(), 11);
}

TEST(JournalFlusher, AFailedWriteIsSeenByTheProducerAndHaltsTheSequencer) {
    Fixture f;
    f.recording.fail_writes();
    f.flusher->start();
    ASSERT_TRUE(f.flusher->submit(bytes_of(32, 5), 0));
    for (int i = 0; i < 5'000 && !f.flusher->failed(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    ASSERT_TRUE(f.flusher->failed());
    EXPECT_FALSE(f.flusher->submit(bytes_of(32, 5), 1));
    EXPECT_FALSE(f.flusher->drain());
    EXPECT_TRUE(f.sequencer.halted());
    EXPECT_LT(f.flusher->durable().get(), 0) << "a block that was not written was called durable";
    f.flusher->stop();
}

TEST(JournalFlusher, AFailedSyncIsTheSameFailure) {
    Fixture f;
    f.recording.fail_syncs();
    f.flusher->start();
    ASSERT_TRUE(f.flusher->submit(bytes_of(32, 6), 0));
    for (int i = 0; i < 5'000 && !f.flusher->failed(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    EXPECT_TRUE(f.flusher->failed());
    EXPECT_LT(f.flusher->durable().get(), 0);
    f.flusher->stop();
}

TEST(JournalFlusher, AProducerWaitingForRoomIsReleasedByAFailure) {
    Fixture f;
    f.recording.fail_syncs();
    f.recording.slow_writes(std::chrono::microseconds{1'000});
    f.flusher->start();
    bool refused = false;
    for (std::int64_t i = 0; i < 100 && !refused; ++i) {
        refused = !f.flusher->submit(bytes_of(32, 7), i);
    }
    EXPECT_TRUE(refused);
    f.flusher->stop();
}

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kUid = 100;

OrderCommand add_user(std::int64_t uid) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ADD_USER;
    cmd.uid = uid;
    return cmd;
}

OrderCommand deposit(std::int64_t uid,
                     std::int32_t currency,
                     std::int64_t amount,
                     std::int64_t transaction) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = uid;
    cmd.symbol = currency;
    cmd.price = amount;
    cmd.order_id = transaction;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    return cmd;
}

std::unique_ptr<PipelinedExchangeCore> make_core(SnapshotStorage& storage,
                                                 bool group_commit,
                                                 std::size_t compressors = 0) {
    auto core = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 256,
                                             .matching_shards = 2,
                                             .risk_shards = 2,
                                             .journaling_enabled = true,
                                             .group_commit = group_commit,
                                             .journal_compressors = compressors,
                                             .msgs_in_group_limit = 16});
    core->set_storage(storage);
    return core;
}

void send(PipelinedExchangeCore& core, const std::vector<OrderCommand>& stream) {
    std::int64_t last = -1;
    testing::PipelinedFeed feed{core};
    for (const OrderCommand& cmd : stream) {
        last = feed.send(cmd);
    }
    ASSERT_TRUE(core.await(last));
}

std::vector<OrderCommand> deposits(std::int64_t users, std::int64_t each) {
    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;
    for (std::int64_t uid = kUid; uid < kUid + users; ++uid) {
        stream.push_back(add_user(uid));
        for (std::int64_t i = 0; i < each; ++i) {
            stream.push_back(deposit(uid, i % 2 == 0 ? kUsd : kXbt, 10 + i, transaction++));
        }
    }
    return stream;
}

TEST(JournalFailure, ACoreStoppedByItsDiskSaysWhy) {
    const std::string full = std::make_error_code(std::errc::no_space_on_device).message();
    for (const bool group_commit : {false, true}) {
        RecordingStorage storage;
        auto core = make_core(storage, group_commit);
        std::atomic<int> answered{0};
        core->set_results_handler([&answered](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
                answered.fetch_add(1);
            }
        });
        core->start();
        storage.fail_writes();
        testing::PipelinedFeed feed{*core};
        std::int64_t first = PipelinedExchangeCore::kRefused;
        std::int64_t last = PipelinedExchangeCore::kRefused;
        for (const OrderCommand& cmd : deposits(4, 10)) {
            if (const std::int64_t sequence = feed.send(cmd); sequence >= 0) {
                first = first < 0 ? sequence : first;
                last = sequence;
            }
        }
        EXPECT_FALSE(core->await(last)) << "group commit " << group_commit;
        EXPECT_FALSE(core->await(first)) << "group commit " << group_commit;
        core->stop();
        EXPECT_EQ(answered.load(), 0) << "group commit " << group_commit;
        ASSERT_TRUE(core->failed()) << "group commit " << group_commit;
        EXPECT_NE(core->failure().what.find(full), std::string::npos)
            << "group commit " << group_commit << ": " << core->failure().what;
    }
}

TEST(JournalFailure, NothingOfABlockThatWasNotWrittenIsAnswered) {
    RecordingStorage storage;
    auto core = make_core(storage, false);
    std::atomic<int> answered{0};
    core->set_results_handler([&answered](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
            answered.fetch_add(1);
        }
    });
    core->start();
    storage.hold_syncs();
    testing::PipelinedFeed feed{*core};
    const std::int64_t written = feed.send(add_user(kUid));
    ASSERT_GE(written, 0);
    ASSERT_TRUE(storage.await_sync(std::chrono::seconds{10}));
    std::int64_t first = PipelinedExchangeCore::kRefused;
    std::int64_t last = PipelinedExchangeCore::kRefused;
    for (std::int64_t i = 0; i < 20; ++i) {
        last = feed.send(deposit(kUid, kUsd, 10 + i, i + 1));
        ASSERT_GE(last, 0);
        first = first < 0 ? last : first;
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    while (core->stage_positions().grouping < last && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_GE(core->stage_positions().grouping, last);
    storage.fail_writes();
    storage.release_syncs();
    while (core->stage_positions().results < last && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_GE(core->stage_positions().results, last)
        << "the results stage did not go past the failed block";
    ASSERT_TRUE(core->failed());
    EXPECT_LT(first, core->failure().sequence)
        << "the failed block held one command: nothing here is tested";
    EXPECT_EQ(answered.load(), 1) << "commands of a block that was not written were answered";
    EXPECT_TRUE(core->await(written)) << "the command whose block was written";
    EXPECT_FALSE(core->await(first))
        << "a command of the failed block, before the one it failed on";
    EXPECT_FALSE(core->await(last));
    core->stop();
}

class GroupCommit : public ::testing::TestWithParam<std::size_t> {};

INSTANTIATE_TEST_SUITE_P(Compressors,
                         GroupCommit,
                         ::testing::Values(std::size_t{0}, std::size_t{1}, std::size_t{3}));

TEST_P(GroupCommit, NothingIsAnsweredBeforeItIsSynced) {
    RecordingStorage storage;
    storage.slow_syncs(std::chrono::microseconds{300});
    auto core = make_core(storage, true, GetParam());
    std::atomic<std::int64_t> answered{0};
    std::atomic<bool> early{false};
    core->set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::SHUTDOWN_SIGNAL) {
            return;
        }
        const std::int64_t n = answered.fetch_add(1) + 1;
        if (n % 16 == 0 && storage.synced_commands() < static_cast<std::size_t>(n)) {
            early.store(true);
        }
    });
    // Each part goes once the one before is written: a producer running ahead would fill the ring
    // into the first block, which nothing answers until it syncs, so no block could follow it.
    constexpr std::array<std::size_t, 5> kParts{0, 1, 21, 41, 61};
    const std::vector<OrderCommand> stream = deposits(12, 40);
    storage.hold_syncs();
    core->start();
    testing::PipelinedFeed feed{*core};
    bool sent = true;
    const auto send_part = [&stream, &feed, &sent](std::size_t from, std::size_t to) {
        for (std::size_t i = from; i < to; ++i) {
            sent = feed.send(stream[i]) >= 0 && sent;
        }
    };
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{30};
    const auto written_to = [&storage, &deadline](std::size_t blocks) {
        while (storage.written() < blocks && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        return storage.written() >= blocks;
    };
    send_part(kParts[0], kParts[1]);
    const bool held = storage.await_sync(std::chrono::seconds{30});
    std::size_t behind = 0;
    for (std::size_t at = 1; held && behind + 1 == at && at + 1 < kParts.size(); ++at) {
        const std::size_t before = storage.written();
        send_part(kParts[at], kParts[at + 1]);
        if (written_to(before + 1)) {
            behind = at;
        }
    }
    const std::int64_t answered_while_held = answered.load();
    storage.release_syncs();
    const std::vector<OrderCommand> rest(
        stream.begin() + static_cast<std::ptrdiff_t>(kParts.back()), stream.end());
    send(*core, rest);
    core->stop();
    ASSERT_TRUE(sent) << "a command was refused";
    ASSERT_TRUE(held) << "no sync began";
    EXPECT_EQ(behind, kParts.size() - 2) << "a part sent behind the held sync was not written";
    EXPECT_EQ(answered_while_held, 0) << "a command was answered while no sync had ended";
    ASSERT_FALSE(core->failed()) << core->failure().what;
    EXPECT_FALSE(early.load()) << "a command was answered that the synced blocks did not hold";
    EXPECT_EQ(storage.synced_commands(), static_cast<std::size_t>(answered.load()));
    EXPECT_GT(core->journal_blocks(), core->journal_syncs()) << "no sync covered more than a block";
}

TEST_P(GroupCommit, TheStateIsTheOneWithoutIt) {
    const std::size_t compressors = GetParam();
    const auto run = [compressors](bool group_commit) {
        MemorySnapshotStorage storage;
        EXPECT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, group_commit, compressors);
        core->start();
        send(*core, deposits(12, 40));
        core->stop();
        EXPECT_FALSE(core->failed());
        std::vector<StateHash> hashes;
        for (std::int64_t uid = kUid; uid < kUid + 12; ++uid) {
            hashes.push_back(core->profile(uid)->state_hash());
        }
        return hashes;
    };
    EXPECT_EQ(run(true), run(false));
}

TEST_P(GroupCommit, ARestartFromASnapshotAndItsJournalLandsWhereTheCoreWas) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    std::vector<StateHash> before;
    {
        auto core = make_core(storage, true, GetParam());
        core->start();
        send(*core, deposits(6, 20));
        ASSERT_EQ(core->snapshot(7, 1), CommandResultCode::SUCCESS);
        std::vector<OrderCommand> more;
        for (std::int64_t uid = kUid; uid < kUid + 6; ++uid) {
            more.push_back(deposit(uid, kUsd, 5, 1'000 + uid));
        }
        send(*core, more);
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        for (std::int64_t uid = kUid; uid < kUid + 6; ++uid) {
            before.push_back(core->profile(uid)->state_hash());
        }
    }
    auto restored = make_core(storage, true, GetParam());
    ASSERT_TRUE(restored->recover(7));
    std::vector<StateHash> after;
    for (std::int64_t uid = kUid; uid < kUid + 6; ++uid) {
        after.push_back(restored->profile(uid)->state_hash());
    }
    EXPECT_EQ(before, after);
}

TEST(BulkLoad, EachAccountLivesOnTheShardThatOwnsIt) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make_core(storage, true);
        core->start();
        AddAccountsCommand load;
        for (std::int64_t uid = kUid; uid < kUid + 4; ++uid) {
            load.accounts.push_back({.uid = uid, .balances = {{kUsd, 1'000 + uid}}});
        }
        std::int64_t last = -1;
        for (const BinaryFrame& frame : split_into_frames(pack_payload(serialize(load)))) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
            cmd.user_cookie = 1;
            cmd.symbol = frame.last ? -1 : 0;
            cmd.order_id = frame.words[0];
            cmd.price = frame.words[1];
            cmd.reserve_bid_price = frame.words[2];
            cmd.size = frame.words[3];
            cmd.uid = frame.words[4];
            last = core->submit_service(cmd);
        }
        ASSERT_TRUE(core->await(last));

        std::int64_t loaded = 0;
        for (std::int64_t uid = kUid; uid < kUid + 4; ++uid) {
            const auto report = core->single_user_report(uid);
            ASSERT_TRUE(report.has_value());
            EXPECT_EQ(report->balances.at(kUsd), 1'000 + uid) << uid;
            loaded += 1'000 + uid;
        }
        const auto total = core->total_balance_report();
        ASSERT_TRUE(total.has_value());
        EXPECT_EQ(total->account_balances.at(kUsd), loaded);
        ASSERT_EQ(core->snapshot(9, 1), CommandResultCode::SUCCESS);
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }
    auto restored = make_core(storage, true);
    ASSERT_TRUE(restored->recover(9, false)) << "a shard's snapshot holds a user it does not own";
    for (std::int64_t uid = kUid; uid < kUid + 4; ++uid) {
        ASSERT_NE(restored->profile(uid), nullptr) << uid;
        EXPECT_EQ(restored->profile(uid)->balance(kUsd), 1'000 + uid) << uid;
    }
}

TEST(BulkLoad, ALoadWithANegativeBalanceMakesNoUserLiveOrInReplay) {
    const auto frames_of = [](const AddAccountsCommand& load, std::int32_t cookie) {
        std::vector<OrderCommand> out;
        for (const BinaryFrame& frame : split_into_frames(pack_payload(serialize(load)))) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
            cmd.user_cookie = cookie;
            cmd.symbol = frame.last ? -1 : 0;
            cmd.order_id = frame.words[0];
            cmd.price = frame.words[1];
            cmd.reserve_bid_price = frame.words[2];
            cmd.size = frame.words[3];
            cmd.uid = frame.words[4];
            out.push_back(cmd);
        }
        return out;
    };
    AddAccountsCommand refused;
    refused.accounts = {{.uid = kUid, .balances = {{kUsd, 1'000}}},
                        {.uid = kUid + 1, .balances = {{kUsd, 500}, {kXbt, -1}}}};
    AddAccountsCommand good;
    good.accounts = {{.uid = kUid + 2, .balances = {{kUsd, 700}}}};

    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make_core(storage, true);
        core->start();
        ASSERT_EQ(core->snapshot(9, 1), CommandResultCode::SUCCESS);
        std::vector<OrderCommand> stream = frames_of(refused, 1);
        const std::vector<OrderCommand> after = frames_of(good, 2);
        stream.insert(stream.end(), after.begin(), after.end());
        send(*core, stream);
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        EXPECT_EQ(core->profile(kUid), nullptr) << "an account of a refused load was made";
        EXPECT_EQ(core->profile(kUid + 1), nullptr);
        ASSERT_NE(core->profile(kUid + 2), nullptr);
    }
    auto restored = make_core(storage, true);
    ASSERT_TRUE(restored->recover(9));
    EXPECT_EQ(restored->profile(kUid), nullptr) << "the replay made an account of a refused load";
    EXPECT_EQ(restored->profile(kUid + 1), nullptr);
    ASSERT_NE(restored->profile(kUid + 2), nullptr);
    EXPECT_EQ(restored->profile(kUid + 2)->balance(kUsd), 700);
}

TEST(StopAndStart, ACommandAfterARestartIsDecidedAsReplayDecidesIt) {
    constexpr std::int32_t kPair = 401;
    const CoreSymbolSpecification pair{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .symbol_id = kPair,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
    const auto bid = [](std::int64_t id) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.uid = kUid;
        cmd.symbol = kPair;
        cmd.order_id = id;
        cmd.action = OrderAction::BID;
        cmd.order_type = OrderType::GTC;
        cmd.price = 100;
        cmd.reserve_bid_price = 100;
        cmd.size = 10;
        return cmd;
    };
    const auto make = [&](SnapshotStorage& storage) {
        auto core = std::make_unique<PipelinedExchangeCore>(
            ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 256,
                                                 .journaling_enabled = true,
                                                 .msgs_in_group_limit = 64,
                                                 .max_group_duration = std::chrono::hours{1}});
        core->set_storage(storage);
        EXPECT_EQ(core->add_symbol(pair), CommandResultCode::SUCCESS);
        return core;
    };

    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    StateHash live = 0;
    {
        auto core = make(storage);
        core->start();
        send(*core, {add_user(kUid), deposit(kUid, kUsd, 1'000, 1)});
        ASSERT_EQ(core->snapshot(7, 1), CommandResultCode::SUCCESS);
        OrderCommand cancel{};
        cancel.command = OrderCommandType::CANCEL_ORDER;
        cancel.uid = kUid;
        cancel.symbol = kPair;
        cancel.order_id = 1;
        send(*core, {bid(1), cancel});
        core->stop();
        core->start();
        send(*core, {bid(2)});
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        ASSERT_EQ(core->profile(kUid)->balance(kUsd), 0) << "the second bid holds everything";
        live = core->profile(kUid)->state_hash();
    }
    auto restored = make(storage);
    ASSERT_TRUE(restored->recover(7));
    EXPECT_EQ(restored->profile(kUid)->balance(kUsd), 0);
    EXPECT_EQ(restored->profile(kUid)->state_hash(), live);
}

TEST_P(GroupCommit, ADiskThatFailsStopsTheCoreAndStopDoesNotHang) {
    RecordingStorage storage;
    auto core = make_core(storage, true, GetParam());
    core->start();
    send(*core, deposits(2, 5));
    storage.fail_syncs();
    testing::PipelinedFeed feed{*core};
    std::int64_t last = -1;
    for (int i = 0; i < 200 && !core->failed(); ++i) {
        last = feed.send(deposit(kUid, kUsd, 1, 5'000 + i));
        std::this_thread::sleep_for(std::chrono::microseconds{200});
    }
    EXPECT_TRUE(core->failed());
    EXPECT_FALSE(core->await(last));
    core->stop();
}

TEST(GroupCommitThreads, TheStageThreadCountIsTheSame) {
    PipelineConfig off{.matching_shards = 2,
                       .risk_shards = 2,
                       .journaling_enabled = true,
                       .group_commit = false,
                       .journal_compressors = 0};
    PipelineConfig on = off;
    on.group_commit = true;
    on.journal_compressors = 3;
    EXPECT_EQ(PipelinedExchangeCore::stage_thread_count(off),
              PipelinedExchangeCore::stage_thread_count(on));
}

} // namespace
} // namespace oeme::core
