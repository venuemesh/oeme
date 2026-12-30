// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/stream_feed.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <fstream>
#include <cstdio>
#include <span>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include <algorithm>
#include <atomic>
#include <csignal>
#include <functional>
#include <new>
#include <sys/mman.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include "persistence/persistence_support.hpp"

namespace oeme::core {
namespace {

using namespace persistence_testing;

TEST(Persistence, TheJournalForASnapshotHoldsExactlyWhatCameAfterIt) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    auto core = make_core(storage, 1, 1);
    core->start();
    run(*core, setup_stream());
    const std::vector<OrderCommand> part_one = trading_stream(0xA11CE, 50, 1);
    run(*core, part_one);

    ASSERT_EQ(core->snapshot(7'777, 1), CommandResultCode::SUCCESS);

    const std::vector<OrderCommand> part_two = trading_stream(0xBEE, 20, 100'000);
    run(*core, part_two);
    core->stop();

    const auto journal = storage.read_journal(7'777);
    ASSERT_TRUE(journal.has_value());

    std::vector<std::int64_t> sequences;
    EXPECT_EQ(JournalEnd::CLEAN,
              read_journal(*journal, [&sequences](const OrderCommand&, std::int64_t s) {
                  sequences.push_back(s);
              }));
    ASSERT_EQ(sequences.size(), part_two.size());
    for (std::size_t i = 1; i < sequences.size(); ++i) {
        ASSERT_EQ(sequences[i], sequences[i - 1] + 1) << "a gap at " << i;
    }
}

TEST(Persistence, TheJournalKeepsWhatTheRingKeepsBesideItsSlots) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    auto core = make_core(storage, 1, 2);
    core->start();
    run(*core, setup_stream());
    std::vector<OrderCommand> trading = trading_stream(0xC00C1E, 400, 1);
    std::vector<std::int32_t> sent_cookies;
    for (std::size_t i = 0; i < trading.size(); ++i) {
        if (trading[i].command == OrderCommandType::PLACE_ORDER && i % 3 != 0) {
            trading[i].user_cookie = static_cast<std::int32_t>(500 + i);
            sent_cookies.push_back(trading[i].user_cookie);
        }
    }
    run(*core, trading);
    core->stop();

    const auto journal = storage.read_journal(0);
    ASSERT_TRUE(journal.has_value());
    std::vector<std::int32_t> journaled_cookies;
    std::vector<std::int64_t> groups;
    EXPECT_EQ(JournalEnd::CLEAN, read_journal(*journal, [&](const OrderCommand& cmd, std::int64_t) {
                  if (cmd.command == OrderCommandType::PLACE_ORDER && cmd.user_cookie >= 500) {
                      journaled_cookies.push_back(cmd.user_cookie);
                  }
                  groups.push_back(cmd.events_group);
              }));
    EXPECT_EQ(journaled_cookies, sent_cookies);

    ASSERT_GT(groups.size(), trading.size());
    for (std::size_t i = 1; i < groups.size(); ++i) {
        ASSERT_GE(groups[i], groups[i - 1]) << "a group went back at record " << i;
    }
    // make_core closes a group every 64 commands.
    EXPECT_GE(groups.back() - groups.front(), static_cast<std::int64_t>(trading.size() / 64) - 1);
}

TEST(Persistence, TwoSnapshotsSplitTheJournalExactly) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    auto core = make_core(storage, 2, 1);
    core->start();
    run(*core, setup_stream());
    const auto part_one = trading_stream(0xA11CE, 60, 1);
    run(*core, part_one);
    ASSERT_EQ(core->snapshot(8'101, 1), CommandResultCode::SUCCESS);

    const auto part_two = trading_stream(0xBEE, 60, 100'000);
    run(*core, part_two);
    ASSERT_EQ(core->snapshot(8'102, 2), CommandResultCode::SUCCESS);

    const auto part_three = trading_stream(0xCAFE, 40, 200'000);
    run(*core, part_three);
    core->stop();

    const auto count = [&storage](std::int64_t id) {
        const auto journal = storage.read_journal(id);
        if (!journal.has_value()) {
            return std::size_t{0};
        }
        std::size_t n = 0;
        EXPECT_EQ(JournalEnd::CLEAN,
                  read_journal(*journal, [&n](const OrderCommand&, std::int64_t) { ++n; }));
        return n;
    };

    // Plus one: the PERSIST_STATE_RISK record closes the journal it ends.
    EXPECT_EQ(count(8'101), part_two.size() + 1) << "journal 8101";
    EXPECT_EQ(count(8'102), part_three.size()) << "journal 8102";
}

TEST(Persistence, ACleanShutdownSettlesEverythingItMatched) {
    // Repeated: a shutdown that cut settlement short would lose money only some of the time.
    for (int attempt = 0; attempt < 8; ++attempt) {
        MemorySnapshotStorage storage;
        ASSERT_TRUE(storage.start_journal(0));

        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0xA11CE + static_cast<std::uint64_t>(attempt), 800, 1));
        core->stop();

        core->start();
        const auto balances = core->total_balance_report();
        ASSERT_TRUE(balances.has_value()) << "attempt " << attempt;
        EXPECT_TRUE(balances->identity_holds())
            << "attempt " << attempt << ": the shutdown left money unaccounted for";
        core->stop();
    }
}

TEST(Persistence, TheSamePersistScenarioTwiceGivesTheSameState) {
    const auto once = [] {
        MemorySnapshotStorage storage;
        EXPECT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 2, 1);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0xA11CE, 600, 1));
        EXPECT_EQ(core->snapshot(1, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xBEE, 600, 100'000));
        EXPECT_EQ(core->snapshot(2, 2), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xCAFE, 400, 200'000));
        core->stop();
        return observe(*core);
    };

    const Observed first = once();
    for (int i = 0; i < 5; ++i) {
        ASSERT_NO_FATAL_FAILURE(expect_same(first, once(), "run " + std::to_string(i)));
    }
}

TEST(Persistence, ACoreRestartsFromFilesOnDisk) {
    oeme::test::TempFolder folder{"core"};

    Observed before;
    std::int64_t snapshot_id = 8'800;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};

        storage.set_max_journal_file_size(4'096);
        ASSERT_TRUE(storage.start_journal(0));

        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0xD15C, 900, 1));

        ASSERT_EQ(core->snapshot(snapshot_id, 1'700'000'999'000), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xF11E, 900, 100'000));

        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    for (const std::int32_t instance : {0, 1}) {
        for (const SnapshotModule module :
             {SnapshotModule::RISK_ENGINE, SnapshotModule::MATCHING_ENGINE}) {
            const std::filesystem::path path =
                folder.path()
                / ("exch_" + std::to_string(snapshot_id) + "_" + std::string{file_tag(module)}
                   + std::to_string(instance) + ".snapshot");
            EXPECT_TRUE(std::filesystem::exists(path)) << path.string();
        }
    }
    EXPECT_TRUE(std::filesystem::exists(folder.path() / "exch.audit"));
    EXPECT_TRUE(std::filesystem::exists(
        folder.path() / ("exch_" + std::to_string(snapshot_id) + "_0001.journal")));

    FileSnapshotStorage reopened{folder.path(), "exch"};
    auto restored = make_core(reopened, 2, 2);
    ASSERT_TRUE(restored->recover(snapshot_id)) << "the core would not start from its own files";

    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "from disk"));
    EXPECT_TRUE(restored->validate_internal_state());
    restored->start();
    const auto balances = restored->total_balance_report();
    ASSERT_TRUE(balances.has_value());
    EXPECT_TRUE(balances->identity_holds());
    restored->stop();
}

class PartitionAtATime final : public SnapshotStorage {
public:
    explicit PartitionAtATime(FileSnapshotStorage& under) : under_{under} {}

    [[nodiscard]] bool store(std::int64_t id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        return under_.store(id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return under_.load(id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return under_.exists(id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t id) override { return under_.start_journal(id); }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return under_.append_journal(block);
    }
    [[nodiscard]] bool discard_journal(std::int64_t id) override {
        return under_.discard_journal(id);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t id) override {
        ++whole_;
        return under_.read_journal(id);
    }
    [[nodiscard]] std::optional<std::vector<std::vector<std::byte>>> read_journal_parts(
        std::int64_t id) override {
        ++whole_;
        return under_.read_journal_parts(id);
    }
    [[nodiscard]] std::vector<std::int32_t> journal_partitions(std::int64_t base) override {
        return under_.journal_partitions(base);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal_partition(
        std::int64_t base,
        std::int32_t partition) override {
        std::optional<std::vector<std::byte>> bytes =
            under_.read_journal_partition(base, partition);
        if (bytes.has_value()) {
            ++partitions_;
            largest_[base] = std::max(largest_[base], bytes->size());
        }
        return bytes;
    }

    int whole_ = 0;
    int partitions_ = 0;
    std::map<std::int64_t, std::size_t> largest_;

private:
    FileSnapshotStorage& under_;
};

TEST(Persistence, RecoveryHoldsOnePartitionOfTheJournalAtATime) {
    oeme::test::TempFolder folder{"partitions"};
    constexpr std::size_t kPartition = 1'024;
    Observed before;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        storage.set_max_journal_file_size(kPartition);
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(1, 1'700'000'999'000), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 12; ++burst) {
            run(*core,
                trading_stream(0x11A0U + static_cast<std::uint64_t>(burst), 60, 1 + burst * 1'000));
        }
        ASSERT_EQ(core->snapshot(2, 1'700'000'999'500), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 12; ++burst) {
            run(*core, trading_stream(0x11B0U + static_cast<std::uint64_t>(burst), 60,
                                      100'000 + burst * 1'000));
        }
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    FileSnapshotStorage files{folder.path(), "exch"};
    ASSERT_GE(files.journal_partitions(1).size(), 3U);
    ASSERT_GE(files.journal_partitions(2).size(), 3U);
    PartitionAtATime reader{files};
    auto restored = make_core(reader, 2, 2);
    ASSERT_TRUE(restored->recover(2));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "a partition at a time"));
    EXPECT_EQ(reader.whole_, 0) << "the journal was read whole";
    EXPECT_GE(reader.partitions_, 3);
    for (const std::int64_t base : {1, 2}) {
        std::size_t whole = 0;
        for (const std::int32_t partition : files.journal_partitions(base)) {
            whole += files.read_journal_partition(base, partition)->size();
        }
        EXPECT_LT(reader.largest_[base], whole) << "base " << base;
    }

    reader.whole_ = 0;
    auto older = make_core(reader, 2, 2);
    ASSERT_TRUE(older->recover(1));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*older), "across two bases"));
    EXPECT_EQ(reader.whole_, 0);
}

TEST(Persistence, ARestoreRefusesAJournalWithAPartitionMissingInTheMiddle) {
    oeme::test::TempFolder folder{"partition_hole"};
    constexpr std::size_t kPartition = 1'024;
    Observed before;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        storage.set_max_journal_file_size(kPartition);
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(1, 1'700'000'999'000), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 12; ++burst) {
            run(*core,
                trading_stream(0x12A0U + static_cast<std::uint64_t>(burst), 60, 1 + burst * 1'000));
        }
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    {
        FileSnapshotStorage whole{folder.path(), "exch"};
        ASSERT_GE(whole.journal_partitions(1).size(), 3U);
        auto core = make_core(whole, 2, 2);
        ASSERT_TRUE(core->recover_stopped(whole, 1).has_value());
        ASSERT_TRUE(core->replay_journal_after(whole, 1)) << "every partition there";
        core->settle_replay();
        ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*core), "every partition"));
    }

    FileSnapshotStorage holed{folder.path(), "exch"};
    ASSERT_TRUE(holed.drop_journal_partition(1, 2));
    {
        auto core = make_core(holed, 2, 2);
        ASSERT_TRUE(core->recover_stopped(holed, 1).has_value());
        EXPECT_FALSE(core->replay_journal_after(holed, 1)) << "replayed across a missing partition";
    }
    ASSERT_TRUE(holed.drop_journal_partition(1, 1));
    {
        auto core = make_core(holed, 2, 2);
        ASSERT_TRUE(core->recover_stopped(holed, 1).has_value());
        EXPECT_FALSE(core->replay_journal_after(holed, 1));
    }
}

TEST(Persistence, ACoreThatRecoveredKeepsJournalingAgainstTheSnapshotItStartedFrom) {
    oeme::test::TempFolder folder{"resume"};
    constexpr std::int64_t kSnapshot = 9'100;

    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0x5EED, 700, 1));
        ASSERT_EQ(core->snapshot(kSnapshot, 1'700'000'999'000), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xB0B, 500, 100'000));
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    Observed after_second_run;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 2, 2);
        ASSERT_TRUE(core->recover(kSnapshot));
        core->start();
        run(*core, trading_stream(0xC0C0A, 500, 200'000));
        core->stop();
        after_second_run = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto third = make_core(storage, 2, 2);
    ASSERT_TRUE(third->recover(kSnapshot));
    ASSERT_NO_FATAL_FAILURE(
        expect_same(after_second_run, observe(*third), "after recovering twice"));
    EXPECT_TRUE(third->validate_internal_state());
}

class CountingStorage final : public SnapshotStorage {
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
        ++writes_;
        bytes_ += block.size();
        // About a disk write and sync, so messages queue behind it whatever the schedule.
        std::this_thread::sleep_for(std::chrono::microseconds{200});
        return true;
    }

    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t) override {
        return std::nullopt;
    }
    [[nodiscard]] bool discard_journal(std::int64_t) override { return true; }

    [[nodiscard]] std::size_t writes() const noexcept { return writes_; }
    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

private:
    std::size_t writes_ = 0;
    std::size_t bytes_ = 0;
};

TEST(Persistence, TheJournalWritesOncePerBatchAndNotOncePerMessage) {
    CountingStorage storage;
    auto core = make_core(storage, 1, 1);
    core->start();

    run(*core, setup_stream());
    const std::vector<OrderCommand> stream = trading_stream(0xBA7C4, 4'000, 1);
    run(*core, stream);
    core->stop();

    EXPECT_GT(storage.writes(), 0U) << "nothing was journaled at all";
    EXPECT_LT(storage.writes(), stream.size() / 4)
        << storage.writes() << " journal writes for " << stream.size()
        << " messages: the buffer is being flushed per message rather than per batch";
    EXPECT_GT(storage.bytes(), 0U);
}

} // namespace
} // namespace oeme::core
