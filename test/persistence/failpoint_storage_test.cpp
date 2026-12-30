// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/failpoint.hpp"
#include "oeme/core/persistence/archive.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <cerrno>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace oeme::core {
namespace {

#if OEME_FAILPOINTS

std::vector<std::byte> bytes_of(std::string_view text) {
    std::vector<std::byte> out;
    for (const char c : text) {
        out.push_back(static_cast<std::byte>(c));
    }
    return out;
}

std::string text_of(std::span<const std::byte> bytes) {
    std::string out;
    for (const std::byte b : bytes) {
        out.push_back(static_cast<char>(b));
    }
    return out;
}

std::size_t files_ending(const std::filesystem::path& folder, std::string_view suffix) {
    std::size_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator{folder}) {
        if (entry.path().filename().string().ends_with(suffix)) {
            ++count;
        }
    }
    return count;
}

class StoreFailpoint : public ::testing::Test {
protected:
    void SetUp() override { failpoint::clear_all(); }
    void TearDown() override { failpoint::clear_all(); }

    oeme::test::TempFolder folder_{"failpoint_store"};
    const std::vector<std::byte> body_ = bytes_of("a snapshot body");
};

using StoreFailpointDeathTest = StoreFailpoint;

TEST_F(StoreFailpoint, AJournalPartitionThatCannotOpenFailsTheAppendWithItsError) {
    FileSnapshotStorage store{folder_.path(), "exch"};
    ASSERT_TRUE(store.start_journal(1));
    failpoint::set("journal.open", failpoint::Action::FAIL, EMFILE);
    EXPECT_FALSE(store.append_journal(bytes_of("block")));
    EXPECT_EQ(store.journal_error(), std::error_code(EMFILE, std::generic_category()));
    EXPECT_EQ(failpoint::hits("journal.open"), 1U);
}

TEST_F(StoreFailpoint, AJournalWriteThatFailsFailsTheAppendAndKeepsTheBlocksBefore) {
    FileSnapshotStorage store{folder_.path(), "exch"};
    ASSERT_TRUE(store.start_journal(1));
    ASSERT_TRUE(store.append_journal(bytes_of("first;")));
    failpoint::set("journal.write", failpoint::Action::FAIL, EIO);
    EXPECT_FALSE(store.append_journal(bytes_of("second;")));
    EXPECT_EQ(store.journal_error(), std::error_code(EIO, std::generic_category()));
    const auto back = store.read_journal(1);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "first;");
}

TEST_F(StoreFailpoint, AJournalSyncThatFailsEndsJournaling) {
    FileSnapshotStorage store{folder_.path(), "exch"};
    ASSERT_TRUE(store.start_journal(1));
    failpoint::set("journal.sync", failpoint::Action::FAIL, EIO, 1, 1);
    EXPECT_FALSE(store.append_journal(bytes_of("unsynced;")));
    EXPECT_EQ(store.journal_error(), std::error_code(EIO, std::generic_category()));
    // Linux reports a failed writeback once; a later sync succeeds over the lost data.
    EXPECT_FALSE(store.append_journal(bytes_of("after;")));
    EXPECT_FALSE(store.sync_journal());
}

TEST_F(StoreFailpoint, ASyncOfFoundPartitionsThatFailsSaysSo) {
    {
        FileSnapshotStorage writer{folder_.path(), "exch"};
        ASSERT_TRUE(writer.start_journal(1));
        ASSERT_TRUE(writer.append_journal(bytes_of("found;")));
    }
    FileSnapshotStorage store{folder_.path(), "exch"};
    failpoint::set("journal.sync", failpoint::Action::FAIL, EIO);
    EXPECT_FALSE(store.sync_journal_parts(1));
    EXPECT_EQ(store.journal_error(), std::error_code(EIO, std::generic_category()));
    failpoint::clear("journal.sync");
    FileSnapshotStorage again{folder_.path(), "exch"};
    EXPECT_TRUE(again.sync_journal_parts(1));
}

TEST_F(StoreFailpoint, AFullDiskPartWayThroughALoadKeepsEveryBlockBeforeTheOneItHit) {
    FileSnapshotStorage store{folder_.path(), "exch"};
    ASSERT_TRUE(store.start_journal(1));
    constexpr int kBlocks = 2'000;
    constexpr int kFull = 1'234;
    failpoint::set("journal.write", failpoint::Action::FAIL, ENOSPC, kFull);
    std::string expected;
    int taken = 0;
    for (int i = 1; i <= kBlocks; ++i) {
        const std::string block = "block " + std::to_string(i) + ";";
        if (!store.append_journal_unsynced(bytes_of(block))) {
            break;
        }
        expected += block;
        ++taken;
        if (i % 64 == 0) {
            ASSERT_TRUE(store.sync_journal()) << "block " << i;
        }
    }
    EXPECT_EQ(taken, kFull - 1);
    EXPECT_EQ(store.journal_error(), std::error_code(ENOSPC, std::generic_category()));
    const auto back = store.read_journal(1);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), expected) << "every block before the full disk, and nothing of it";
}

TEST_F(StoreFailpoint, EachSnapshotPointFailsTheStoreAndLeavesNoFile) {
    for (const char* point :
         {"snapshot.open", "snapshot.write", "snapshot.sync", "snapshot.link"}) {
        failpoint::clear_all();
        FileSnapshotStorage store{folder_.path(), "exch"};
        failpoint::set(point, failpoint::Action::FAIL, ENOSPC);
        EXPECT_FALSE(store.store(7, 70, 0, SnapshotModule::RISK_ENGINE, 0, body_)) << point;
        EXPECT_EQ(failpoint::hits(point), 1U) << point;
        EXPECT_FALSE(store.exists(7, SnapshotModule::RISK_ENGINE, 0)) << point;
        EXPECT_EQ(files_ending(folder_.path(), ".tmp"), 0U) << point << ": a scratch file is left";
        EXPECT_EQ(files_ending(folder_.path(), ".snapshot"), 0U) << point;
        failpoint::clear(point);
        EXPECT_TRUE(store.store(7, 70, 0, SnapshotModule::RISK_ENGINE, 0, body_))
            << point << ": the same id stores once the point is cleared";
        ASSERT_TRUE(store.drop_snapshot(7));
    }
}

TEST_F(StoreFailpoint, ARetentionDeleteThatFailsKeepsTheFileAndSaysSo) {
    FileSnapshotStorage store{folder_.path(), "exch"};
    ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    ASSERT_TRUE(store.start_journal(1));
    ASSERT_TRUE(store.append_journal(bytes_of("old;")));
    ASSERT_TRUE(store.start_journal(2));
    const std::filesystem::path partition = store.journal_path(1, 1);
    const std::filesystem::path part = store.snapshot_path(1, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(std::filesystem::exists(partition));

    failpoint::set("retention.delete", failpoint::Action::FAIL, EIO);
    EXPECT_FALSE(store.drop_journal_partition(1, 1));
    EXPECT_TRUE(std::filesystem::exists(partition));
    EXPECT_FALSE(store.drop_snapshot(1));
    EXPECT_TRUE(std::filesystem::exists(part));

    failpoint::clear("retention.delete");
    EXPECT_TRUE(store.drop_journal_partition(1, 1));
    EXPECT_FALSE(std::filesystem::exists(partition));
    EXPECT_TRUE(store.drop_snapshot(1));
    EXPECT_FALSE(std::filesystem::exists(part));
}

TEST_F(StoreFailpoint, AnArchiveCommandThatCannotRunFailsThePassAndArchivesNothing) {
    {
        FileSnapshotStorage store{folder_.path() / "run-1", "node"};
        ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    }
    const Archive archive{folder_.path(), "node", "true %p"};
    failpoint::set("archive.command", failpoint::Action::FAIL, EIO, 1, 1);
    const ArchivePass failed = archive.run();
    EXPECT_EQ(failed.failed, 1U);
    EXPECT_EQ(failed.failed_status, -1);
    EXPECT_EQ(failed.archived, 0U);
    EXPECT_GE(failed.pending, 1U);
    const ArchivePass next = archive.run();
    EXPECT_EQ(next.failed, 0U) << "the next pass runs the command";
    EXPECT_GE(next.archived, 1U);
}

TEST_F(StoreFailpoint, AFolderListingCutShortIsUnreadableNeverAShorterList) {
    FileSnapshotStorage store{folder_.path(), "exch"};
    ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    ASSERT_TRUE(store.store(2, 20, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    ASSERT_TRUE(store.start_journal(1));
    ASSERT_TRUE(store.append_journal(bytes_of("one;")));
    ASSERT_TRUE(store.start_journal(2));
    ASSERT_TRUE(store.append_journal(bytes_of("two;")));

    const auto cut_short = [] {
        failpoint::set("folder.list", failpoint::Action::FAIL, EIO, 1, 1);
    };
    cut_short();
    try {
        static_cast<void>(store.journal_partitions(1));
        ADD_FAILURE() << "a partition list cut short was taken whole";
    } catch (const JournalUnreadable& error) {
        EXPECT_EQ(error.code(), std::error_code(EIO, std::generic_category()));
    }
    cut_short();
    EXPECT_THROW(static_cast<void>(store.snapshot_ids(SnapshotModule::RISK_ENGINE, 0)),
                 JournalUnreadable);
    cut_short();
    EXPECT_THROW(static_cast<void>(store.journal_base_ids()), JournalUnreadable);
    cut_short();
    EXPECT_FALSE(store.snapshot_bytes(1).has_value());
    cut_short();
    EXPECT_FALSE(store.drop_snapshot(1)) << "a part not listed would be left behind";
    EXPECT_TRUE(store.exists(1, SnapshotModule::RISK_ENGINE, 0)) << "dropped on half a listing";

    failpoint::clear("folder.list");
    EXPECT_EQ(store.journal_partitions(1), (std::vector<std::int32_t>{1}));
    EXPECT_EQ(store.snapshot_ids(SnapshotModule::RISK_ENGINE, 0),
              (std::vector<std::int64_t>{1, 2}));
    EXPECT_EQ(store.journal_base_ids(), (std::vector<std::int64_t>{1, 2}));
    EXPECT_TRUE(store.snapshot_bytes(1).has_value());
    EXPECT_TRUE(store.drop_snapshot(1));
}

TEST_F(StoreFailpoint, AnArchivePassWhoseListingIsCutShortFailsNamingTheFolderAndRunsNoCommand) {
    {
        FileSnapshotStorage store{folder_.path() / "run-1", "node"};
        ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
        ASSERT_TRUE(store.store(2, 20, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    }
    const Archive archive{folder_.path(), "node", "true %p"};
    failpoint::set("folder.list", failpoint::Action::FAIL, EIO, 1, 1);
    const ArchivePass failed = archive.run();
    EXPECT_EQ(failed.failed, 1U);
    EXPECT_EQ(failed.failed_file, "run-1");
    EXPECT_EQ(failed.failed_status, -1);
    EXPECT_EQ(failed.archived, 0U) << "a command ran on half a listing";
    EXPECT_EQ(failpoint::hits("archive.command"), 0U);

    const ArchivePass next = archive.run();
    EXPECT_EQ(next.failed, 0U);
    EXPECT_EQ(next.archived, 2U);
}

TEST_F(StoreFailpoint, AnArchivePassWhoseJournalDirListingIsCutShortFailsNamingJournalDir) {
    {
        FileSnapshotStorage store{folder_.path() / "run-1", "node"};
        ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
        ASSERT_TRUE(store.store(2, 20, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    }
    std::uint64_t in_run = 0;
    for (const auto& entry : std::filesystem::directory_iterator{folder_.path() / "run-1"}) {
        static_cast<void>(entry);
        ++in_run;
    }
    const Archive archive{folder_.path(), "node", "true %p"};
    const std::uint64_t before = failpoint::hits("folder.list");
    failpoint::set("folder.list", failpoint::Action::FAIL, EIO, in_run + 1, 1);
    const ArchivePass failed = archive.run();
    EXPECT_EQ(failpoint::hits("folder.list") - before, in_run + 1) << "the cut fell elsewhere";
    EXPECT_EQ(failed.failed, 1U);
    EXPECT_EQ(failed.failed_file, ".");
    EXPECT_EQ(failed.failed_status, -1);
    EXPECT_EQ(failed.archived, 0U) << "a command ran on half a listing";
    EXPECT_EQ(failpoint::hits("archive.command"), 0U);

    const ArchivePass next = archive.run();
    EXPECT_EQ(next.failed, 0U);
    EXPECT_EQ(next.archived, 2U);
}

TEST_F(StoreFailpointDeathTest, AKillInTheMiddleOfAJournalWriteRecoversTheBlocksBefore) {
    EXPECT_EXIT(([&] {
                    FileSnapshotStorage store{folder_.path(), "exch"};
                    if (store.start_journal(1) && store.append_journal(bytes_of("first;"))
                        && store.append_journal(bytes_of("second;"))) {
                        failpoint::set("journal.write", failpoint::Action::KILL);
                        static_cast<void>(store.append_journal(bytes_of("third;")));
                    }
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    FileSnapshotStorage recovered{folder_.path(), "exch"};
    EXPECT_TRUE(recovered.sync_journal_parts(1));
    const auto back = recovered.read_journal(1);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "first;second;");
}

TEST_F(StoreFailpointDeathTest, AKillBeforeASnapshotIsNamedLeavesNoSnapshotAndTheIdFree) {
    for (const char* point : {"snapshot.sync", "snapshot.link"}) {
        EXPECT_EXIT(([&] {
                        FileSnapshotStorage store{folder_.path(), "exch"};
                        failpoint::set(point, failpoint::Action::KILL);
                        static_cast<void>(
                            store.store(3, 30, 0, SnapshotModule::RISK_ENGINE, 0, body_));
                        std::exit(0);
                    }()),
                    ::testing::KilledBySignal(SIGKILL), "")
            << point;
        FileSnapshotStorage recovered{folder_.path(), "exch"};
        EXPECT_FALSE(recovered.exists(3, SnapshotModule::RISK_ENGINE, 0)) << point;
        EXPECT_FALSE(recovered.load(3, SnapshotModule::RISK_ENGINE, 0).has_value()) << point;
        ASSERT_TRUE(recovered.store(3, 30, 0, SnapshotModule::RISK_ENGINE, 0, body_)) << point;
        const auto loaded = recovered.load(3, SnapshotModule::RISK_ENGINE, 0);
        ASSERT_TRUE(loaded.has_value()) << point;
        EXPECT_EQ(*loaded, body_) << point;
        ASSERT_TRUE(recovered.drop_snapshot(3));
    }
}

TEST_F(StoreFailpoint, ASnapshotFailpointStillFailsTheStore) {
    const std::vector<std::byte> big((std::size_t{3} << 20U) + 17U, std::byte{0x6B});
    for (const char* point : {"snapshot.write", "snapshot.sync"}) {
        failpoint::clear_all();
        FileSnapshotStorage store{folder_.path(), "exch"};
        failpoint::set(point, failpoint::Action::FAIL, EIO);
        EXPECT_FALSE(store.store(8, 80, 0, SnapshotModule::MATCHING_ENGINE, 0, big)) << point;
        EXPECT_EQ(failpoint::hits(point), 1U) << point << ": once a part, not once a slice";
        EXPECT_FALSE(store.exists(8, SnapshotModule::MATCHING_ENGINE, 0)) << point;
        EXPECT_EQ(files_ending(folder_.path(), ".tmp"), 0U) << point << ": a scratch file is left";
        EXPECT_EQ(files_ending(folder_.path(), ".snapshot"), 0U) << point;
        failpoint::clear(point);
        ASSERT_TRUE(store.store(8, 80, 0, SnapshotModule::MATCHING_ENGINE, 0, big)) << point;
        const auto back = store.load(8, SnapshotModule::MATCHING_ENGINE, 0);
        ASSERT_TRUE(back.has_value()) << point;
        EXPECT_TRUE(*back == big) << point;
        ASSERT_TRUE(store.drop_snapshot(8));
    }
}

TEST_F(StoreFailpointDeathTest, AKillAsAJournalPartitionIsOpenedLeavesTheOneBeforeWhole) {
    EXPECT_EXIT(([&] {
                    FileSnapshotStorage store{folder_.path(), "exch"};
                    if (store.start_journal(1) && store.append_journal(bytes_of("first;"))
                        && store.start_journal(2)) {
                        failpoint::set("journal.open", failpoint::Action::KILL);
                        static_cast<void>(store.append_journal(bytes_of("second;")));
                    }
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    FileSnapshotStorage recovered{folder_.path(), "exch"};
    EXPECT_TRUE(recovered.sync_journal_parts(1));
    const auto before = recovered.read_journal(1);
    ASSERT_TRUE(before.has_value());
    EXPECT_EQ(text_of(*before), "first;");
    EXPECT_FALSE(std::filesystem::exists(recovered.journal_path(2, 1)))
        << "killed before the open: no partition of base 2";
    EXPECT_TRUE(recovered.journal_partitions(2).empty());
    ASSERT_TRUE(recovered.start_journal(2));
    ASSERT_TRUE(recovered.append_journal(bytes_of("second;")));
    const auto after = recovered.read_journal(2);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(text_of(*after), "second;");
}

TEST_F(StoreFailpointDeathTest, AKillAsTheJournalIsSyncedKeepsWhatTheKernelWasGiven) {
    EXPECT_EXIT(([&] {
                    FileSnapshotStorage store{folder_.path(), "exch"};
                    if (store.start_journal(1) && store.append_journal(bytes_of("first;"))) {
                        failpoint::set("journal.sync", failpoint::Action::KILL);
                        static_cast<void>(store.append_journal(bytes_of("second;")));
                    }
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    // Written before the sync it waited for: a killed process loses nothing the kernel took.
    FileSnapshotStorage recovered{folder_.path(), "exch"};
    EXPECT_TRUE(recovered.sync_journal_parts(1));
    const auto back = recovered.read_journal(1);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "first;second;");
    ASSERT_TRUE(recovered.start_journal(1));
    ASSERT_TRUE(recovered.append_journal(bytes_of("third;")));
    const auto resumed = recovered.read_journal(1);
    ASSERT_TRUE(resumed.has_value());
    EXPECT_EQ(text_of(*resumed), "first;second;third;");
}

TEST_F(StoreFailpointDeathTest, AKillAsASnapshotIsOpenedOrWrittenLeavesTheSnapshotBeforeIt) {
    const std::vector<std::byte> older = bytes_of("the snapshot before");
    {
        FileSnapshotStorage store{folder_.path(), "exch"};
        ASSERT_TRUE(store.store(2, 20, 0, SnapshotModule::RISK_ENGINE, 0, older));
    }
    for (const char* point : {"snapshot.open", "snapshot.write"}) {
        EXPECT_EXIT(([&] {
                        FileSnapshotStorage store{folder_.path(), "exch"};
                        failpoint::set(point, failpoint::Action::KILL);
                        static_cast<void>(
                            store.store(3, 30, 0, SnapshotModule::RISK_ENGINE, 0, body_));
                        std::exit(0);
                    }()),
                    ::testing::KilledBySignal(SIGKILL), "")
            << point;
        FileSnapshotStorage recovered{folder_.path(), "exch"};
        EXPECT_FALSE(recovered.exists(3, SnapshotModule::RISK_ENGINE, 0)) << point;
        EXPECT_EQ(recovered.snapshot_ids(SnapshotModule::RISK_ENGINE, 0),
                  (std::vector<std::int64_t>{2}))
            << point;
        const auto kept = recovered.load(2, SnapshotModule::RISK_ENGINE, 0);
        ASSERT_TRUE(kept.has_value()) << point;
        EXPECT_EQ(*kept, older) << point;
        ASSERT_TRUE(recovered.store(3, 30, 0, SnapshotModule::RISK_ENGINE, 0, body_)) << point;
        const auto loaded = recovered.load(3, SnapshotModule::RISK_ENGINE, 0);
        ASSERT_TRUE(loaded.has_value()) << point;
        EXPECT_EQ(*loaded, body_) << point;
        ASSERT_TRUE(recovered.drop_snapshot(3));
    }
}

TEST_F(StoreFailpointDeathTest, AKillAsRetentionDeletesLeavesTheFilesAndTheNextDropTakesThem) {
    {
        FileSnapshotStorage store{folder_.path(), "exch"};
        ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
        ASSERT_TRUE(store.start_journal(1));
        ASSERT_TRUE(store.append_journal(bytes_of("old;")));
        ASSERT_TRUE(store.store(2, 20, 0, SnapshotModule::RISK_ENGINE, 0, body_));
        ASSERT_TRUE(store.start_journal(2));
        ASSERT_TRUE(store.append_journal(bytes_of("new;")));
    }
    FileSnapshotStorage probe{folder_.path(), "exch"};
    const std::filesystem::path partition = probe.journal_path(1, 1);
    const std::filesystem::path part = probe.snapshot_path(1, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(std::filesystem::exists(partition));
    ASSERT_TRUE(std::filesystem::exists(part));

    EXPECT_EXIT(([&] {
                    FileSnapshotStorage store{folder_.path(), "exch"};
                    failpoint::set("retention.delete", failpoint::Action::KILL);
                    static_cast<void>(store.drop_journal_partition(1, 1));
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    EXPECT_TRUE(std::filesystem::exists(partition));
    EXPECT_EXIT(([&] {
                    FileSnapshotStorage store{folder_.path(), "exch"};
                    failpoint::set("retention.delete", failpoint::Action::KILL);
                    static_cast<void>(store.drop_snapshot(1));
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    EXPECT_TRUE(std::filesystem::exists(part));

    FileSnapshotStorage recovered{folder_.path(), "exch"};
    const auto old_journal = recovered.read_journal(1);
    ASSERT_TRUE(old_journal.has_value());
    EXPECT_EQ(text_of(*old_journal), "old;");
    const auto old_snapshot = recovered.load(1, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(old_snapshot.has_value());
    EXPECT_EQ(*old_snapshot, body_);
    EXPECT_TRUE(recovered.drop_journal_partition(1, 1));
    EXPECT_FALSE(std::filesystem::exists(partition));
    EXPECT_TRUE(recovered.drop_snapshot(1));
    EXPECT_FALSE(std::filesystem::exists(part));
    const auto newer = recovered.load(2, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(newer.has_value());
    EXPECT_EQ(*newer, body_);
    const auto new_journal = recovered.read_journal(2);
    ASSERT_TRUE(new_journal.has_value());
    EXPECT_EQ(text_of(*new_journal), "new;");
}

TEST_F(StoreFailpointDeathTest, AKillAsTheArchiveCommandRunsMarksNothingAndTheNextPassCopiesIt) {
    {
        FileSnapshotStorage store{folder_.path() / "run-1", "node"};
        ASSERT_TRUE(store.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body_));
    }
    const std::filesystem::path part =
        FileSnapshotStorage{folder_.path() / "run-1", "node"}.snapshot_path(
            1, SnapshotModule::RISK_ENGINE, 0);
    EXPECT_EXIT(([&] {
                    const Archive archive{folder_.path(), "node", "true %p"};
                    failpoint::set("archive.command", failpoint::Action::KILL);
                    static_cast<void>(archive.run());
                    std::exit(0);
                }()),
                ::testing::KilledBySignal(SIGKILL), "");
    const Archive archive{folder_.path(), "node", "true %p"};
    EXPECT_FALSE(archive.may_drop(part)) << "killed before the copy: not marked as copied";
    const ArchivePass next = archive.run();
    EXPECT_EQ(next.failed, 0U);
    EXPECT_GE(next.archived, 1U);
    EXPECT_TRUE(archive.may_drop(part));
    FileSnapshotStorage recovered{folder_.path() / "run-1", "node"};
    const auto loaded = recovered.load(1, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(*loaded, body_);
}

#else

TEST(StoreFailpoint, NeedsABuildWithFailpoints) {
    GTEST_SKIP() << "OEME_FAILPOINTS is off in this build";
}

#endif

} // namespace
} // namespace oeme::core
