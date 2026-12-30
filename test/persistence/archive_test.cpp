// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/archive.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

std::string copy_to(const std::filesystem::path& to) {
    return "mkdir -p \"" + to.string() + "/$(dirname %f)\" && cp %p \"" + to.string() + "\"/%f";
}

struct Runs {
    std::filesystem::path dir;
    std::filesystem::path snapshot_1;
    std::filesystem::path journal_1_1;
    std::filesystem::path journal_1_2;
    std::filesystem::path snapshot_5;
    std::filesystem::path journal_5_1;
};

Runs make_runs(const std::filesystem::path& dir) {
    Runs runs{.dir = dir,
              .snapshot_1 = {},
              .journal_1_1 = {},
              .journal_1_2 = {},
              .snapshot_5 = {},
              .journal_5_1 = {}};
    const std::vector<std::byte> body(64, std::byte{7});
    {
        FileSnapshotStorage two{dir / "run-2", "node"};
        EXPECT_TRUE(two.store(5, 50, 0, SnapshotModule::RISK_ENGINE, 0, body));
        runs.snapshot_5 = two.snapshot_path(5, SnapshotModule::RISK_ENGINE, 0);
        runs.journal_5_1 = two.journal_path(5, 1);
    }
    {
        FileSnapshotStorage one{dir / "run-1", "node"};
        EXPECT_TRUE(one.store(1, 10, 0, SnapshotModule::RISK_ENGINE, 0, body));
        runs.snapshot_1 = one.snapshot_path(1, SnapshotModule::RISK_ENGINE, 0);
        runs.journal_1_1 = one.journal_path(1, 1);
        runs.journal_1_2 = one.journal_path(1, 2);
    }
    for (const auto& file : {runs.journal_5_1, runs.journal_1_2, runs.journal_1_1}) {
        std::ofstream{file} << "partition";
    }
    return runs;
}

TEST(Archive, CopiesEveryClosedFileOldestFirstButTheNewestRunsNewestPartition) {
    const test::TempFolder folder{"archive"};
    const Runs runs = make_runs(folder.path() / "journal");
    const std::filesystem::path to = folder.path() / "copies";
    const Archive archive{runs.dir, "node", copy_to(to)};
    const ArchivePass pass = archive.run();
    EXPECT_EQ(pass.archived, 4U);
    EXPECT_EQ(pass.failed, 0U);
    EXPECT_EQ(pass.pending, 0U);
    for (const auto& file :
         {runs.snapshot_1, runs.journal_1_1, runs.journal_1_2, runs.snapshot_5}) {
        EXPECT_TRUE(archive.may_drop(file)) << file;
        EXPECT_TRUE(std::filesystem::exists(to / file.lexically_relative(runs.dir))) << file;
    }
    EXPECT_FALSE(archive.may_drop(runs.journal_5_1)) << "the partition appended to";
    EXPECT_FALSE(std::filesystem::exists(to / "run-2" / runs.journal_5_1.filename()));
    EXPECT_EQ(archive.run().archived, 0U) << "copied once";

    std::ofstream{runs.dir / "run-2"
                  / FileSnapshotStorage{runs.dir / "run-2", "node"}.journal_path(5, 2).filename()}
        << "partition";
    EXPECT_EQ(archive.run().archived, 1U);
    EXPECT_TRUE(archive.may_drop(runs.journal_5_1));
}

TEST(Archive, AFailedCommandStopsThePassAndItsFilesStay) {
    const test::TempFolder folder{"archive_fails"};
    const Runs runs = make_runs(folder.path() / "journal");
    const Archive archive{runs.dir, "node", "exit 3"};
    const ArchivePass pass = archive.run();
    EXPECT_EQ(pass.archived, 0U);
    EXPECT_EQ(pass.failed, 1U);
    EXPECT_EQ(pass.failed_status, 3);
    EXPECT_EQ(pass.failed_file, runs.snapshot_1.lexically_relative(runs.dir).string());
    EXPECT_EQ(pass.pending, 4U);
    EXPECT_GE(pass.oldest_pending_s, 0);
    EXPECT_FALSE(archive.may_drop(runs.snapshot_1));

    FileSnapshotStorage store{runs.dir / "run-1", "node"};
    store.set_archive(&archive);
    EXPECT_FALSE(store.drop_journal_partition(1, 1));
    EXPECT_FALSE(store.drop_snapshot(1));
    EXPECT_TRUE(std::filesystem::exists(runs.journal_1_1));
    EXPECT_TRUE(std::filesystem::exists(runs.snapshot_1));
}

TEST(Archive, AStoreDeletesWhatWasCopiedAndTheMarkGoesWithIt) {
    const test::TempFolder folder{"archive_drops"};
    const Runs runs = make_runs(folder.path() / "journal");
    const Archive archive{runs.dir, "node", copy_to(folder.path() / "copies")};
    ASSERT_EQ(archive.run().archived, 4U);
    FileSnapshotStorage store{runs.dir / "run-1", "node"};
    store.set_archive(&archive);
    EXPECT_TRUE(store.drop_journal_partition(1, 1));
    EXPECT_TRUE(store.drop_snapshot(1));
    EXPECT_FALSE(std::filesystem::exists(runs.journal_1_1));
    EXPECT_FALSE(std::filesystem::exists(runs.snapshot_1));
    EXPECT_FALSE(archive.may_drop(runs.journal_1_1)) << "the mark outlived the file";
    EXPECT_FALSE(archive.may_drop(runs.snapshot_1)) << "the mark outlived the snapshot";
    EXPECT_TRUE(std::filesystem::is_directory(runs.dir / ".archived" / "run-1"));
}

TEST(Archive, PathsAreQuotedForTheShell) {
    const test::TempFolder folder{"archive_quotes"};
    const Runs runs = make_runs(folder.path() / "it's a journal");
    // Enough partitions that no directory happens to list them in order.
    const FileSnapshotStorage one{runs.dir / "run-1", "node"};
    for (std::int32_t partition = 12; partition >= 3; --partition) {
        std::ofstream{one.journal_path(1, partition)} << "partition";
    }
    const Archive archive{runs.dir, "node",
                          "test -f %p && echo %f >> \"" + (folder.path() / "list").string()
                              + "\" # 100%%"};
    EXPECT_EQ(archive.command_for(runs.snapshot_1).find("100%"),
              archive.command_for(runs.snapshot_1).size() - 4);
    const ArchivePass pass = archive.run();
    EXPECT_EQ(pass.failed, 0U) << pass.failed_file;
    EXPECT_EQ(pass.archived, 14U);
    std::ifstream list{folder.path() / "list"};
    std::vector<std::string> copied;
    for (std::string line; std::getline(list, line);) {
        copied.push_back(line);
    }
    std::vector<std::filesystem::path> files{runs.snapshot_1};
    for (std::int32_t partition = 1; partition <= 12; ++partition) {
        files.push_back(one.journal_path(1, partition));
    }
    files.push_back(runs.snapshot_5);
    std::vector<std::string> oldest_first;
    for (const auto& file : files) {
        oldest_first.push_back(file.lexically_relative(runs.dir).string());
    }
    EXPECT_EQ(copied, oldest_first);
    EXPECT_EQ(Archive(runs.dir, "node", "%f").command_for(runs.snapshot_1),
              "'" + oldest_first.front() + "'");
}

} // namespace
} // namespace oeme::core
