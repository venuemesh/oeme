// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/storage.hpp"

#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>

#include <atomic>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <latch>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <vector>

#include <sys/resource.h>

namespace oeme::core {
namespace {

std::vector<std::byte> bytes_of(std::string_view text) {
    std::vector<std::byte> out;
    out.reserve(text.size());
    for (const char c : text) {
        out.push_back(static_cast<std::byte>(c));
    }
    return out;
}

std::string text_of(std::span<const std::byte> bytes) {
    std::string out;
    out.reserve(bytes.size());
    for (const std::byte b : bytes) {
        out.push_back(static_cast<char>(b));
    }
    return out;
}

struct MemoryUnderTest {
    MemorySnapshotStorage store;
};

struct FileUnderTest {
    oeme::test::TempFolder folder{"contract"};
    FileSnapshotStorage store{folder.path(), "exch"};
};

template <typename UnderTest>
class StorageContract : public ::testing::Test {
protected:
    UnderTest under_test_;
    SnapshotStorage& store() { return under_test_.store; }
};

using Stores = ::testing::Types<MemoryUnderTest, FileUnderTest>;

class StoreNames {
public:
    template <typename T>
    static std::string GetName(int index) {
        if constexpr (std::is_same_v<T, MemoryUnderTest>) {
            return "Memory";
        } else if constexpr (std::is_same_v<T, FileUnderTest>) {
            return "Disk";
        } else {
            return std::to_string(index);
        }
    }
};

TYPED_TEST_SUITE(StorageContract, Stores, StoreNames);

TYPED_TEST(StorageContract, WhatWasStoredComesBackByteForByte) {
    const std::vector<std::byte> body = bytes_of("the state of risk engine zero");
    ASSERT_TRUE(this->store().store(9, 400, 1'700'000'000, SnapshotModule::RISK_ENGINE, 0, body));

    const auto back = this->store().load(9, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(*back, body);
}

TYPED_TEST(StorageContract, AnEmptyBodyIsStillASnapshot) {
    ASSERT_TRUE(this->store().store(9, 0, 0, SnapshotModule::MATCHING_ENGINE, 0, {}));
    EXPECT_TRUE(this->store().exists(9, SnapshotModule::MATCHING_ENGINE, 0));

    const auto back = this->store().load(9, SnapshotModule::MATCHING_ENGINE, 0);
    ASSERT_TRUE(back.has_value());
    EXPECT_TRUE(back->empty());
}

TYPED_TEST(StorageContract, ASnapshotIdIsNeverWrittenTwice) {
    ASSERT_TRUE(this->store().store(9, 400, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("first")));
    EXPECT_FALSE(
        this->store().store(9, 900, 2, SnapshotModule::RISK_ENGINE, 0, bytes_of("second")));

    const auto back = this->store().load(9, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "first") << "the refused write overwrote the snapshot anyway";
}

TYPED_TEST(StorageContract, ModuleAndInstanceMakeDifferentSnapshots) {
    ASSERT_TRUE(
        this->store().store(9, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("risk zero")));
    ASSERT_TRUE(this->store().store(9, 1, 1, SnapshotModule::RISK_ENGINE, 1, bytes_of("risk one")));
    ASSERT_TRUE(
        this->store().store(9, 1, 1, SnapshotModule::MATCHING_ENGINE, 0, bytes_of("match zero")));

    EXPECT_EQ(text_of(*this->store().load(9, SnapshotModule::RISK_ENGINE, 0)), "risk zero");
    EXPECT_EQ(text_of(*this->store().load(9, SnapshotModule::RISK_ENGINE, 1)), "risk one");
    EXPECT_EQ(text_of(*this->store().load(9, SnapshotModule::MATCHING_ENGINE, 0)), "match zero");
}

TYPED_TEST(StorageContract, SnapshotIdsDoNotShareStorage) {
    ASSERT_TRUE(this->store().store(9, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("nine")));
    ASSERT_TRUE(this->store().store(10, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("ten")));

    EXPECT_EQ(text_of(*this->store().load(9, SnapshotModule::RISK_ENGINE, 0)), "nine");
    EXPECT_EQ(text_of(*this->store().load(10, SnapshotModule::RISK_ENGINE, 0)), "ten");
}

TYPED_TEST(StorageContract, ASnapshotsSizeIsItsPartsTogether) {
    ASSERT_TRUE(
        this->store().store(9, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("risk zero")));
    ASSERT_TRUE(
        this->store().store(9, 1, 1, SnapshotModule::MATCHING_ENGINE, 1, bytes_of("match one!")));
    ASSERT_TRUE(
        this->store().store(19, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("another id")));
    const std::uint64_t header = std::is_same_v<TypeParam, FileUnderTest> ? 16 : 0;
    EXPECT_EQ(this->store().snapshot_bytes(9), std::optional<std::uint64_t>{9 + 10 + 2 * header});
    EXPECT_EQ(this->store().snapshot_bytes(19), std::optional<std::uint64_t>{10 + header});
    EXPECT_EQ(this->store().snapshot_bytes(1), std::optional<std::uint64_t>{0}) << "none stored";
}

TYPED_TEST(StorageContract, WhatWasNeverStoredIsNothing) {
    EXPECT_FALSE(this->store().load(9, SnapshotModule::RISK_ENGINE, 0).has_value());
    EXPECT_FALSE(this->store().exists(9, SnapshotModule::RISK_ENGINE, 0));

    ASSERT_TRUE(this->store().store(9, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("x")));

    EXPECT_TRUE(this->store().exists(9, SnapshotModule::RISK_ENGINE, 0));
    EXPECT_FALSE(this->store().exists(10, SnapshotModule::RISK_ENGINE, 0));
    EXPECT_FALSE(this->store().exists(9, SnapshotModule::MATCHING_ENGINE, 0));
    EXPECT_FALSE(this->store().exists(9, SnapshotModule::RISK_ENGINE, 1));
}

TYPED_TEST(StorageContract, TheJournalComesBackInTheOrderItWasWritten) {
    ASSERT_TRUE(this->store().start_journal(9));
    ASSERT_TRUE(this->store().append_journal(bytes_of("one ")));
    ASSERT_TRUE(this->store().append_journal(bytes_of("two ")));
    ASSERT_TRUE(this->store().append_journal(bytes_of("three")));

    const auto back = this->store().read_journal(9);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "one two three");
}

TYPED_TEST(StorageContract, AJournalNothingWasAppendedToIsNothing) {
    ASSERT_TRUE(this->store().start_journal(9));
    EXPECT_FALSE(this->store().read_journal(9).has_value());

    EXPECT_TRUE(this->store().append_journal({}));
    EXPECT_FALSE(this->store().read_journal(9).has_value()) << "an empty block created a journal";
}

TYPED_TEST(StorageContract, EachBaseKeepsItsOwnJournal) {
    ASSERT_TRUE(this->store().start_journal(9));
    ASSERT_TRUE(this->store().append_journal(bytes_of("before")));
    ASSERT_TRUE(this->store().start_journal(10));
    ASSERT_TRUE(this->store().append_journal(bytes_of("after")));

    EXPECT_EQ(text_of(*this->store().read_journal(9)), "before");
    EXPECT_EQ(text_of(*this->store().read_journal(10)), "after");
}

TYPED_TEST(StorageContract, StartingAJournalAgainResumesItRatherThanReplacingIt) {
    ASSERT_TRUE(this->store().start_journal(9));
    ASSERT_TRUE(this->store().append_journal(bytes_of("before ")));

    ASSERT_TRUE(this->store().start_journal(10));
    ASSERT_TRUE(this->store().append_journal(bytes_of("elsewhere")));

    ASSERT_TRUE(this->store().start_journal(9));
    ASSERT_TRUE(this->store().append_journal(bytes_of("after")));

    EXPECT_EQ(text_of(*this->store().read_journal(9)), "before after");
    EXPECT_EQ(text_of(*this->store().read_journal(10)), "elsewhere");
}

TYPED_TEST(StorageContract, AJournalCutToNothingIsStillListedAndRead) {
    ASSERT_TRUE(this->store().start_journal(5));
    ASSERT_TRUE(this->store().append_journal(bytes_of("abcdef")));
    ASSERT_TRUE(this->store().start_journal(6));
    ASSERT_TRUE(this->store().truncate_journal_partition(5, 1, 0));

    EXPECT_EQ(this->store().journal_base_ids(), (std::vector<std::int64_t>{5}))
        << "a journal cut to nothing is still there; one nothing was appended to is not";
    EXPECT_EQ(this->store().journal_partitions(5), (std::vector<std::int32_t>{1}));
    const std::optional<std::vector<std::byte>> back = this->store().read_journal(5);
    ASSERT_TRUE(back.has_value()) << "a cut journal reads as empty, not as absent";
    EXPECT_TRUE(back->empty());
    EXPECT_FALSE(this->store().truncate_journal_partition(5, 1, 1)) << "it has no bytes left";

    ASSERT_TRUE(this->store().start_journal(5));
    ASSERT_TRUE(this->store().append_journal(bytes_of("gh")));
    EXPECT_EQ(this->store().journal_base_ids(), (std::vector<std::int64_t>{5}));
    EXPECT_EQ(text_of(*this->store().read_journal(5)), "gh");
}

TYPED_TEST(StorageContract, ReadingAJournalDoesNotConsumeIt) {
    ASSERT_TRUE(this->store().start_journal(9));
    ASSERT_TRUE(this->store().append_journal(bytes_of("payload")));

    EXPECT_EQ(text_of(*this->store().read_journal(9)), "payload");
    EXPECT_EQ(text_of(*this->store().read_journal(9)), "payload");
}

TYPED_TEST(StorageContract, BinaryBytesSurviveTheRoundTrip) {
    std::vector<std::byte> body;
    for (int i = 0; i < 256; ++i) {
        body.push_back(static_cast<std::byte>(i));
    }
    body.push_back(std::byte{0x0D});
    body.push_back(std::byte{0x0A});
    body.push_back(std::byte{0x1A});

    ASSERT_TRUE(this->store().store(9, 1, 1, SnapshotModule::RISK_ENGINE, 0, body));
    const auto back = this->store().load(9, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(*back, body);

    ASSERT_TRUE(this->store().start_journal(9));
    ASSERT_TRUE(this->store().append_journal(body));
    const auto journal = this->store().read_journal(9);
    ASSERT_TRUE(journal.has_value());
    EXPECT_EQ(*journal, body);
}

TYPED_TEST(StorageContract, ALargeBodySurvivesTheRoundTrip) {
    // Bigger than the disk store's read buffer.
    std::vector<std::byte> body;
    body.reserve(200'000);
    for (std::size_t i = 0; i < 200'000; ++i) {
        body.push_back(static_cast<std::byte>(i * 31 % 256));
    }

    ASSERT_TRUE(this->store().store(9, 1, 1, SnapshotModule::MATCHING_ENGINE, 3, body));
    const auto back = this->store().load(9, SnapshotModule::MATCHING_ENGINE, 3);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(*back, body);
}

class DiskStorage : public ::testing::Test {
protected:
    oeme::test::TempFolder folder_{"disk"};
    FileSnapshotStorage store_{folder_.path(), "exch"};

    [[nodiscard]] static std::string read_text(const std::filesystem::path& path) {
        std::ifstream in{path, std::ios::binary};
        std::ostringstream out;
        out << in.rdbuf();
        return out.str();
    }
};

TEST_F(DiskStorage, TheNamesAreTheOnesTheSpecificationGives) {
    EXPECT_EQ(store_.snapshot_path(1234, SnapshotModule::RISK_ENGINE, 0).filename().string(),
              "exch_1234_RE0.snapshot");
    EXPECT_EQ(store_.snapshot_path(1234, SnapshotModule::MATCHING_ENGINE, 3).filename().string(),
              "exch_1234_ME3.snapshot");
    EXPECT_EQ(store_.journal_path(1234, 1).filename().string(), "exch_1234_0001.journal");
    EXPECT_EQ(store_.main_log_path().filename().string(), "exch.audit");

    EXPECT_EQ(store_.journal_path(1, 10).filename().string(), "exch_1_000A.journal");
    EXPECT_EQ(store_.journal_path(1, 255).filename().string(), "exch_1_00FF.journal");
    EXPECT_EQ(store_.journal_path(1, 4'096).filename().string(), "exch_1_1000.journal");
    EXPECT_EQ(store_.journal_path(1, 65'535).filename().string(), "exch_1_FFFF.journal");

    EXPECT_EQ(store_.journal_path(1, 65'536).filename().string(), "exch_1_10000.journal");
    EXPECT_EQ(store_.journal_path(1, 1'048'575).filename().string(), "exch_1_FFFFF.journal");
}

TEST_F(DiskStorage, EverythingLandsInTheFolderItWasGiven) {
    EXPECT_EQ(store_.snapshot_path(1, SnapshotModule::RISK_ENGINE, 0).parent_path(),
              folder_.path());
    EXPECT_EQ(store_.journal_path(1, 1).parent_path(), folder_.path());
    EXPECT_EQ(store_.main_log_path().parent_path(), folder_.path());
}

TEST_F(DiskStorage, TheBytesAreInTheFileTheNameGives) {
    ASSERT_TRUE(store_.store(77, 5, 6, SnapshotModule::MATCHING_ENGINE, 2, bytes_of("engine two")));

    const std::filesystem::path expected = folder_.path() / "exch_77_ME2.snapshot";
    ASSERT_TRUE(std::filesystem::exists(expected)) << "no file called what the format calls it";

    // A 16-byte header ("ECS", a version, the length, a checksum), then the body.
    const std::string file = read_text(expected);
    ASSERT_EQ(file.size(), 16U + 10U);
    EXPECT_EQ(file.substr(0, 3), "ECS");
    EXPECT_EQ(file.substr(16), "engine two");
}

TEST_F(DiskStorage, ASnapshotLeavesNoScratchFileBehind) {
    ASSERT_TRUE(store_.store(77, 5, 6, SnapshotModule::RISK_ENGINE, 0, bytes_of("state")));
    for (const auto& entry : std::filesystem::directory_iterator{folder_.path()}) {
        EXPECT_NE(entry.path().extension(), ".tmp") << entry.path().string();
    }
}

TEST_F(DiskStorage, AScratchFileLeftByACrashDoesNotBlockTheSnapshot) {
    const std::filesystem::path path = store_.snapshot_path(77, SnapshotModule::RISK_ENGINE, 0);
    {
        std::ofstream scratch{path.string() + ".tmp", std::ios::binary};
        scratch << "half of a snapsh";
    }
    EXPECT_FALSE(store_.exists(77, SnapshotModule::RISK_ENGINE, 0));
    EXPECT_FALSE(store_.load(77, SnapshotModule::RISK_ENGINE, 0).has_value());

    ASSERT_TRUE(store_.store(77, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("whole")));
    EXPECT_EQ(text_of(*store_.load(77, SnapshotModule::RISK_ENGINE, 0)), "whole");
}

TEST_F(DiskStorage, ADamagedSnapshotIsRefusedWhole) {
    ASSERT_TRUE(
        store_.store(77, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("balances and positions")));
    const std::filesystem::path path = store_.snapshot_path(77, SnapshotModule::RISK_ENGINE, 0);
    const std::string original = read_text(path);

    for (std::size_t at = 0; at < original.size(); ++at) {
        std::string damaged = original;
        damaged[at] = static_cast<char>(damaged[at] ^ 0x04);
        {
            std::ofstream out{path, std::ios::binary | std::ios::trunc};
            out << damaged;
        }
        EXPECT_FALSE(store_.load(77, SnapshotModule::RISK_ENGINE, 0).has_value())
            << "a flipped bit at byte " << at << " loaded";
    }
}

TEST_F(DiskStorage, ATruncatedOrExtendedSnapshotIsRefused) {
    ASSERT_TRUE(
        store_.store(77, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("balances and positions")));
    const std::filesystem::path path = store_.snapshot_path(77, SnapshotModule::RISK_ENGINE, 0);
    const std::string original = read_text(path);

    for (std::size_t kept = 0; kept < original.size(); ++kept) {
        std::ofstream out{path, std::ios::binary | std::ios::trunc};
        out << original.substr(0, kept);
        out.close();
        EXPECT_FALSE(store_.load(77, SnapshotModule::RISK_ENGINE, 0).has_value())
            << "loaded from the first " << kept << " bytes";
    }

    std::ofstream out{path, std::ios::binary | std::ios::trunc};
    out << original << "x";
    out.close();
    EXPECT_FALSE(store_.load(77, SnapshotModule::RISK_ENGINE, 0).has_value())
        << "a file longer than its header says loaded";
}

TEST_F(DiskStorage, AJournalRollsToANewPartition) {
    store_.set_max_journal_file_size(16);
    ASSERT_TRUE(store_.start_journal(77));

    ASSERT_TRUE(store_.append_journal(bytes_of("0123456789")));
    ASSERT_TRUE(store_.append_journal(bytes_of("abcdef")));
    ASSERT_TRUE(store_.append_journal(bytes_of("rolled")));

    EXPECT_EQ(read_text(folder_.path() / "exch_77_0001.journal"), "0123456789abcdef");
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0002.journal"), "rolled");

    const auto back = store_.read_journal(77);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "0123456789abcdefrolled");
}

TEST_F(DiskStorage, ABlockIsNeverSplitAcrossPartitions) {
    store_.set_max_journal_file_size(8);
    ASSERT_TRUE(store_.start_journal(77));

    const std::string big(100, 'x');
    ASSERT_TRUE(store_.append_journal(bytes_of(big)));

    EXPECT_EQ(read_text(folder_.path() / "exch_77_0001.journal"), big);
    EXPECT_FALSE(std::filesystem::exists(folder_.path() / "exch_77_0002.journal"));
}

TEST_F(DiskStorage, ANewBaseStartsAtPartitionOneAgain) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));
    ASSERT_TRUE(std::filesystem::exists(folder_.path() / "exch_77_0002.journal"));

    ASSERT_TRUE(store_.start_journal(78));
    ASSERT_TRUE(store_.append_journal(bytes_of("cccc")));

    EXPECT_TRUE(std::filesystem::exists(folder_.path() / "exch_78_0001.journal"));
    EXPECT_FALSE(std::filesystem::exists(folder_.path() / "exch_78_0002.journal"))
        << "the partition counter carried over from the previous base";
}

TEST_F(DiskStorage, ResumingABaseLandsOnAFreePartition) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("cccc")));

    EXPECT_EQ(read_text(folder_.path() / "exch_77_0001.journal"), "aaaa");
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0002.journal"), "bbbb");
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0003.journal"), "cccc");
    EXPECT_EQ(text_of(*store_.read_journal(77)), "aaaabbbbcccc");
}

TEST_F(DiskStorage, AStoreOpenedOverAnExistingFolderResumesTheJournalThere) {
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("first run")));

    FileSnapshotStorage reopened{folder_.path(), "exch"};
    ASSERT_TRUE(reopened.start_journal(77));
    ASSERT_TRUE(reopened.append_journal(bytes_of(" second run")));

    EXPECT_EQ(text_of(*reopened.read_journal(77)), "first run second run");
}

TEST_F(DiskStorage, ConcurrentWritersOfOneSnapshotIdLeaveExactlyOneWinner) {
    constexpr int kWriters = 8;
    std::atomic<int> winners{0};
    std::vector<std::thread> threads;
    std::latch start{kWriters};

    for (int i = 0; i < kWriters; ++i) {
        threads.emplace_back([this, i, &winners, &start] {
            start.arrive_and_wait();
            if (store_.store(77, i, i, SnapshotModule::RISK_ENGINE, 0,
                             bytes_of(std::string(64, static_cast<char>('a' + i))))) {
                winners.fetch_add(1);
            }
        });
    }
    for (std::thread& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(winners.load(), 1);

    const auto body = store_.load(77, SnapshotModule::RISK_ENGINE, 0);
    ASSERT_TRUE(body.has_value());
    ASSERT_EQ(body->size(), 64U);
    const std::string text = text_of(*body);
    EXPECT_EQ(text, std::string(64, text[0])) << "the file holds more than one writer's bytes";
}

TEST_F(DiskStorage, AGapFollowedByMorePartitionsIsRefused) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));
    ASSERT_TRUE(store_.append_journal(bytes_of("cccc")));
    ASSERT_TRUE(std::filesystem::exists(folder_.path() / "exch_77_0003.journal"));

    std::filesystem::remove(folder_.path() / "exch_77_0002.journal");

    EXPECT_THROW(static_cast<void>(store_.read_journal(77)), JournalUnreadable);
    try {
        static_cast<void>(store_.read_journal(77));
    } catch (const JournalUnreadable& error) {
        EXPECT_EQ(error.code(), std::errc::no_such_file_or_directory) << error.what();
    }
    int handed = 0;
    EXPECT_THROW(static_cast<void>(store_.for_each_journal_partition(
                     77, [&](std::int32_t, bool, std::span<const std::byte>) { ++handed; })),
                 JournalUnreadable);
    EXPECT_EQ(handed, 1) << "partition 1 is read, and the gap found at 2";
}

TEST_F(DiskStorage, PartitionsAreHandedOutOneAtATimeInOrder) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(78));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));
    ASSERT_TRUE(store_.append_journal(bytes_of("cc")));
    std::vector<std::string> seen;
    std::vector<bool> last;
    ASSERT_TRUE(store_.for_each_journal_partition(
        78, [&](std::int32_t partition, bool is_last, std::span<const std::byte> bytes) {
            seen.push_back(std::to_string(partition) + ":" + text_of(bytes));
            last.push_back(is_last);
        }));
    EXPECT_EQ(seen, (std::vector<std::string>{"1:aaaa", "2:bbbb", "3:cc"}));
    EXPECT_EQ(last, (std::vector<bool>{false, false, true}));
    EXPECT_FALSE(store_.for_each_journal_partition(
        79, [](std::int32_t, bool, std::span<const std::byte>) {}));
}

TEST_F(DiskStorage, AMissingLastPartitionIsStillTheEnd) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    std::filesystem::remove(folder_.path() / "exch_77_0002.journal");

    const auto back = store_.read_journal(77);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(text_of(*back), "aaaa");
}

TEST_F(DiskStorage, AnUnreadablePartitionIsAnErrorNotAnEnd) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    // A directory in the file's place cannot be read even by root, unlike a permission.
    const auto second = folder_.path() / "exch_77_0002.journal";
    std::filesystem::remove(second);
    std::filesystem::create_directory(second);

    EXPECT_THROW(static_cast<void>(store_.read_journal(77)), JournalUnreadable);
    try {
        static_cast<void>(store_.read_journal(77));
    } catch (const JournalUnreadable& error) {
        EXPECT_EQ(error.code(), std::errc::is_a_directory) << error.code().message();
    }
}

TEST_F(DiskStorage, APartitionThatWillNotOpenIsAnErrorNotAnEnd) {
    // A unix socket under the name exists, and `open` refuses it even for root.
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    const auto second = folder_.path() / "exch_77_0002.journal";
    std::filesystem::remove(second);

    const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    ASSERT_GE(fd, 0);
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    const std::string where = second.string();
    ASSERT_LT(where.size(), sizeof(address.sun_path));
    std::copy(where.begin(), where.end(), address.sun_path);
    ASSERT_EQ(::bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);

    EXPECT_THROW(static_cast<void>(store_.read_journal(77)), JournalUnreadable);
    try {
        static_cast<void>(store_.read_journal(77));
    } catch (const JournalUnreadable& error) {
        EXPECT_EQ(error.code(), std::errc::no_such_device_or_address) << error.code().message();
    }
    ::close(fd);
}

TEST_F(DiskStorage, ADiscardedJournalIsSetAsideAndANewOneStartsEmpty) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    ASSERT_TRUE(store_.discard_journal(77));
    EXPECT_FALSE(store_.read_journal(77).has_value());
    EXPECT_TRUE(std::filesystem::exists(folder_.path() / "exch_77_0001.journal.discarded-1"))
        << "set aside, not deleted";

    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("cccc")));
    EXPECT_EQ(text_of(*store_.read_journal(77)), "cccc");

    ASSERT_TRUE(store_.discard_journal(77));
    EXPECT_TRUE(std::filesystem::exists(folder_.path() / "exch_77_0001.journal.discarded-2"))
        << "a second discard keeps the first";
}

TEST_F(DiskStorage, AppendingAfterTheJournalWasDiscardedStartsAFileOfItsOwn) {
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.discard_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    EXPECT_EQ(read_text(folder_.path() / "exch_77_0001.journal.discarded-1"), "aaaa");
    ASSERT_TRUE(store_.read_journal(77).has_value());
    EXPECT_EQ(text_of(*store_.read_journal(77)), "bbbb");
}

TEST_F(DiskStorage, AppendingAfterADiscardOfSeveralPartitionsStartsAtTheFirst) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    for (const char* block : {"aaaa", "bbbb", "cccc"}) {
        ASSERT_TRUE(store_.append_journal(bytes_of(block)));
    }
    ASSERT_TRUE(store_.discard_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("dddd")));
    EXPECT_EQ(store_.journal_partitions(77), std::vector<std::int32_t>{1});
    ASSERT_TRUE(store_.read_journal(77).has_value());
    EXPECT_EQ(text_of(*store_.read_journal(77)), "dddd");
}

TEST_F(DiskStorage, ADiscardNeverRenamesOverAnEarlierOneWhenTheFrontWasLetGo) {
    store_.set_max_journal_file_size(4);
    const auto life = [this](const char* fill) {
        ASSERT_TRUE(store_.start_journal(77));
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(store_.append_journal(bytes_of(fill)));
        }
        ASSERT_TRUE(store_.drop_journal_partition(77, 1));
        ASSERT_TRUE(store_.discard_journal(77));
    };
    life("aaaa");
    life("bbbb");
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0002.journal.discarded-1"), "aaaa");
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0002.journal.discarded-2"), "bbbb");
}

TEST_F(DiskStorage, TheMainLogGetsOneLinePerSnapshotPart) {
    ASSERT_TRUE(store_.store(77, 500, 1'700'000'000'111, SnapshotModule::RISK_ENGINE, 0, {}));
    ASSERT_TRUE(store_.store(77, 500, 1'700'000'000'111, SnapshotModule::MATCHING_ENGINE, 1, {}));

    std::istringstream lines{read_text(store_.main_log_path())};
    std::vector<std::string> line;
    for (std::string one; std::getline(lines, one);) {
        line.push_back(one);
    }
    ASSERT_EQ(line.size(), 2U);

    for (const std::string& text : line) {
        EXPECT_NE(text.find("seq=500"), std::string::npos) << text;
        EXPECT_NE(text.find("timestampNs=1700000000111"), std::string::npos) << text;
        EXPECT_NE(text.find("snapshotId=77"), std::string::npos) << text;
    }
    EXPECT_NE(line[0].find("type=RE"), std::string::npos) << line[0];
    EXPECT_NE(line[0].find("instance=0"), std::string::npos) << line[0];
    EXPECT_NE(line[1].find("type=ME"), std::string::npos) << line[1];
    EXPECT_NE(line[1].find("instance=1"), std::string::npos) << line[1];
}

TEST_F(DiskStorage, ARefusedSnapshotLeavesNoTrace) {
    ASSERT_TRUE(store_.store(77, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("first")));
    EXPECT_FALSE(store_.store(77, 2, 2, SnapshotModule::RISK_ENGINE, 0, bytes_of("second")));

    const std::string log = read_text(store_.main_log_path());
    EXPECT_NE(log.find("seq=1"), std::string::npos);
    EXPECT_EQ(log.find("seq=2"), std::string::npos) << "a refused snapshot was logged: " << log;
}

TEST_F(DiskStorage, AJournalWillNotAdoptAFileItDidNotCreate) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));

    {
        std::ofstream in_the_way{folder_.path() / "exch_77_0002.journal", std::ios::binary};
        in_the_way << "not ours";
    }

    EXPECT_FALSE(store_.journal_error()) << "an error before anything failed";
    EXPECT_FALSE(store_.append_journal(bytes_of("bbbb")));
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0002.journal"), "not ours");
    EXPECT_EQ(store_.journal_error(), std::errc::file_exists) << store_.journal_error().message();
}

TEST_F(DiskStorage, AJournalWriteThatFailsSaysWhy) {
    // A file-size limit makes the write fail; SIGXFSZ is ignored meanwhile or it ends the process.
    ASSERT_TRUE(store_.start_journal(77));
    ::rlimit before{};
    ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &before), 0);
    void (*previous)(int) = std::signal(SIGXFSZ, SIG_IGN);
    ::rlimit small = before;
    small.rlim_cur = 1024;
    ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &small), 0);

    const bool wrote = store_.append_journal(std::vector<std::byte>(8192, std::byte{7}));

    ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &before), 0);
    std::signal(SIGXFSZ, previous);

    EXPECT_FALSE(wrote);
    EXPECT_EQ(store_.journal_error(), std::errc::file_too_large)
        << store_.journal_error().message();
}

TEST_F(DiskStorage, AFailedWriteLeavesTheSnapshotIdFree) {
    // A file-size limit makes the write fail; SIGXFSZ is ignored meanwhile or it ends the process.
    ::rlimit before{};
    ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &before), 0);
    void (*previous)(int) = std::signal(SIGXFSZ, SIG_IGN);

    ::rlimit small = before;
    small.rlim_cur = 1024;
    ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &small), 0);

    const bool wrote = store_.store(77, 1, 1, SnapshotModule::RISK_ENGINE, 0,
                                    std::vector<std::byte>(8192, std::byte{7}));

    ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &before), 0);
    std::signal(SIGXFSZ, previous);

    EXPECT_FALSE(wrote) << "a write that could not finish was reported as durable";
    EXPECT_FALSE(store_.exists(77, SnapshotModule::RISK_ENGINE, 0))
        << "the half-written snapshot is still on disk";

    EXPECT_TRUE(store_.store(77, 2, 2, SnapshotModule::RISK_ENGINE, 0, bytes_of("retry")));
    EXPECT_EQ(text_of(*store_.load(77, SnapshotModule::RISK_ENGINE, 0)), "retry");
}

TEST(DiskStorageFailures, AStoreThatCannotWriteSaysSo) {
    oeme::test::TempFolder parent{"blocked"};
    const std::filesystem::path blocked = parent.path() / "not-a-folder";
    {
        std::ofstream out{blocked};
        out << "in the way";
    }

    FileSnapshotStorage store{blocked, "exch"};
    EXPECT_FALSE(store.store(1, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("x")));
    EXPECT_FALSE(store.exists(1, SnapshotModule::RISK_ENGINE, 0));
    EXPECT_FALSE(store.load(1, SnapshotModule::RISK_ENGINE, 0).has_value());

    EXPECT_TRUE(store.start_journal(1));
    EXPECT_FALSE(store.append_journal(bytes_of("x")));
    EXPECT_EQ(store.journal_error(), std::errc::not_a_directory) << store.journal_error().message();
    EXPECT_THROW(static_cast<void>(store.read_journal(1)), JournalUnreadable);
    try {
        static_cast<void>(store.read_journal(1));
    } catch (const JournalUnreadable& error) {
        EXPECT_EQ(error.code(), std::errc::not_a_directory) << error.what();
    }
}

TEST_F(DiskStorage, NamesThatOnlyLookLikeTheStoresAreNotItsJournalOrItsSnapshots) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));
    ASSERT_TRUE(store_.store(5, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("five")));
    // past int32; its low bits say 1
    for (const char* stray : {"exch_77_100000001.journal",
                              "exch_77_00001.journal", // 1, with a zero too many
                              "exch_77_000FFFF.journal", // FFFF, the same
                              "exch_77_FFFFFFFFFFFFFFFFFF.journal", // past int64
                              "exch_77_0x3.journal", // not hex digits
                              "exch_77_0000.journal", // partition 0
                              "exch_77_80000001.journal", // negative as int32
                              "exch_five_RE0.snapshot", // no number at all
                              "exch_5-3_RE0.snapshot", // 5, and something after it
                              "exch_05_RE0.snapshot"}) { // 5, with a zero too many
        std::ofstream out{folder_.path() / stray};
        out << "stray";
    }

    EXPECT_EQ(store_.journal_partitions(77), (std::vector<std::int32_t>{1, 2}));
    EXPECT_EQ(text_of(*store_.read_journal(77)), "aaaabbbb");
    EXPECT_EQ(store_.snapshot_ids(SnapshotModule::RISK_ENGINE, 0), std::vector<std::int64_t>{5});

    FileSnapshotStorage again{folder_.path(), "exch"};
    ASSERT_TRUE(again.start_journal(77));
    ASSERT_TRUE(again.append_journal(bytes_of("cccc")));
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0003.journal"), "cccc");
}

TEST_F(DiskStorage, AnExchangeWhoseNameIsLongerByANumberKeepsItsOwnFiles) {
    // "exch_5" in the folder of "exch": its snapshot 7 and its journal 7 begin "exch_5_" too.
    FileSnapshotStorage longer{folder_.path(), "exch_5"};
    ASSERT_TRUE(longer.store(7, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("seven")));
    ASSERT_TRUE(longer.start_journal(7));
    ASSERT_TRUE(longer.append_journal(bytes_of("long")));
    ASSERT_TRUE(store_.store(5, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("five")));

    EXPECT_EQ(store_.snapshot_ids(SnapshotModule::RISK_ENGINE, 0), std::vector<std::int64_t>{5});
    EXPECT_TRUE(store_.journal_base_ids().empty());
    EXPECT_TRUE(store_.journal_partitions(5).empty());
    EXPECT_EQ(store_.snapshot_bytes(5),
              std::filesystem::file_size(folder_.path() / "exch_5_RE0.snapshot"));

    ASSERT_TRUE(store_.drop_snapshot(5));
    EXPECT_EQ(longer.snapshot_ids(SnapshotModule::RISK_ENGINE, 0), std::vector<std::int64_t>{7})
        << "dropping snapshot 5 of exch kept snapshot 7 of exch_5";
    EXPECT_EQ(text_of(*longer.read_journal(7)), "long");
}

TEST_F(DiskStorage, AFolderWhoseStateCannotBeReadIsAnUnreadableJournal) {
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    const std::filesystem::path folder = folder_.path();
    std::filesystem::remove_all(folder);
    std::filesystem::create_directory_symlink(folder, folder);

    EXPECT_THROW(static_cast<void>(store_.journal_partitions(77)), JournalUnreadable);
    EXPECT_THROW(static_cast<void>(store_.read_journal(77)), JournalUnreadable);

    std::filesystem::remove(folder);
    std::filesystem::create_directory(folder);
}

TEST_F(DiskStorage, ATruncateCutsAPartitionButNeitherTheOneBeingWrittenNorPastItsEnd) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));

    EXPECT_FALSE(store_.truncate_journal_partition(77, 2, 0)) << "partition 2 is being written";
    EXPECT_FALSE(store_.truncate_journal_partition(77, 3, 0)) << "there is no partition 3";
    EXPECT_FALSE(store_.truncate_journal_partition(77, 1, 5)) << "partition 1 has 4 bytes";
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0001.journal"), "aaaa");

    EXPECT_TRUE(store_.truncate_journal_partition(77, 1, 4));
    EXPECT_TRUE(store_.truncate_journal_partition(77, 1, 2));
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0001.journal"), "aa");
    EXPECT_EQ(read_text(folder_.path() / "exch_77_0002.journal"), "bbbb");
}

TEST(MemoryStorage, ATruncateCutsTheJournalButNotPastItsEnd) {
    MemorySnapshotStorage store;
    ASSERT_TRUE(store.start_journal(5));
    ASSERT_TRUE(store.append_journal(bytes_of("abcdef")));

    EXPECT_FALSE(store.truncate_journal_partition(5, 2, 0))
        << "the memory store has partition 1 only";
    EXPECT_FALSE(store.truncate_journal_partition(6, 1, 0)) << "there is no journal against 6";
    EXPECT_FALSE(store.truncate_journal_partition(5, 1, 7)) << "it has 6 bytes";
    EXPECT_EQ(text_of(*store.read_journal(5)), "abcdef");

    EXPECT_TRUE(store.truncate_journal_partition(5, 1, 6));
    EXPECT_TRUE(store.truncate_journal_partition(5, 1, 3));
    EXPECT_EQ(text_of(*store.read_journal(5)), "abc");
}

TEST(MemoryStorage, AJournalReadAtAnOffsetHasPartitionOneAndNothingPastItsEnd) {
    MemorySnapshotStorage store;
    ASSERT_TRUE(store.start_journal(5));
    ASSERT_TRUE(store.append_journal(bytes_of("abcdef")));
    std::vector<std::byte> into(4);

    EXPECT_FALSE(store.read_journal_at(5, 2, 0, into).has_value());
    EXPECT_FALSE(store.read_journal_at(6, 1, 0, into).has_value());
    EXPECT_EQ(store.read_journal_at(5, 1, 0, into), 4U);
    EXPECT_EQ(text_of(into), "abcd");
    EXPECT_EQ(store.read_journal_at(5, 1, 4, into), 2U);
    EXPECT_EQ(text_of(std::span{into}.first(2)), "ef");
    EXPECT_EQ(store.read_journal_at(5, 1, 6, into), 0U);
}

TEST(MemoryStorage, ThePositionIsWhatWasAppendedAgainstTheBaseNow) {
    MemorySnapshotStorage store;
    ASSERT_TRUE(store.start_journal(5));
    auto at = store.journal_position_now();
    ASSERT_TRUE(at.has_value());
    EXPECT_EQ(at->base, 5);
    EXPECT_EQ(at->partition, 1);
    EXPECT_EQ(at->written, 0U);

    ASSERT_TRUE(store.append_journal(bytes_of("abc")));
    EXPECT_EQ(store.journal_position_now()->written, 3U);

    ASSERT_TRUE(store.start_journal(9));
    at = store.journal_position_now();
    EXPECT_EQ(at->base, 9);
    EXPECT_EQ(at->written, 0U) << "the bytes against 5 are not against 9";
}

TEST(MemoryStorage, TheLogHasOneLinePerSnapshotPartWritten) {
    MemorySnapshotStorage store;
    ASSERT_TRUE(store.store(77, 500, 111, SnapshotModule::RISK_ENGINE, 0, {}));
    ASSERT_TRUE(store.store(77, 500, 111, SnapshotModule::MATCHING_ENGINE, 1, {}));
    EXPECT_FALSE(store.store(77, 501, 112, SnapshotModule::RISK_ENGINE, 0, {}));

    using Entry = MemorySnapshotStorage::LogEntry;
    EXPECT_EQ(store.log(), (std::vector<Entry>{
                               {.sequence = 500,
                                .timestamp = 111,
                                .snapshot_id = 77,
                                .module = SnapshotModule::RISK_ENGINE,
                                .instance = 0},
                               {.sequence = 500,
                                .timestamp = 111,
                                .snapshot_id = 77,
                                .module = SnapshotModule::MATCHING_ENGINE,
                                .instance = 1},
                           }));
}

TEST_F(DiskStorage, JournalBaseIdsListsEveryBaseWithAPartition) {
    store_.set_max_journal_file_size(4);
    ASSERT_TRUE(store_.start_journal(77));
    ASSERT_TRUE(store_.append_journal(bytes_of("aaaa")));
    ASSERT_TRUE(store_.append_journal(bytes_of("bbbb")));
    ASSERT_TRUE(store_.start_journal(5));
    ASSERT_TRUE(store_.append_journal(bytes_of("five")));
    ASSERT_TRUE(store_.start_journal(9));
    ASSERT_TRUE(store_.append_journal(bytes_of("nine")));
    ASSERT_TRUE(store_.discard_journal(9));
    ASSERT_TRUE(store_.start_journal(1'000));
    ASSERT_TRUE(store_.store(5, 1, 1, SnapshotModule::RISK_ENGINE, 0, bytes_of("five")));
    ASSERT_TRUE(store_.store(44, 1, 1, SnapshotModule::DESCRIPTOR, 0, bytes_of("no journal")));
    for (const char* stray : {"exch_88_0000.journal", // partition 0
                              "exch_088_0001.journal", // 88, with a zero too many
                              "exch_x_0001.journal", // no number
                              "exch_66_0001.tmp", // not a journal's extension
                              "exch_67.journal", // no partition
                              "exch_68_00001.journal", // 1, with a zero too many
                              "exch_69_0x1.journal", // not hex digits
                              "other_70_0001.journal", // another exchange's
                              "exch_71_RE0.snapshot"}) {
        std::ofstream out{folder_.path() / stray};
        out << "stray";
    }

    EXPECT_EQ(store_.journal_base_ids(), (std::vector<std::int64_t>{5, 77}))
        << "each base once, in order, and only names this store writes";

    FileSnapshotStorage again{folder_.path(), "exch"};
    EXPECT_EQ(again.journal_base_ids(), (std::vector<std::int64_t>{5, 77}));
    FileSnapshotStorage other{folder_.path(), "other"};
    EXPECT_EQ(other.journal_base_ids(), (std::vector<std::int64_t>{70}));
}

TEST_F(DiskStorage, NoJournalBaseIdsInAnEmptyOrMissingFolder) {
    EXPECT_TRUE(store_.journal_base_ids().empty());
    FileSnapshotStorage missing{folder_.path() / "not-there", "exch"};
    EXPECT_TRUE(missing.journal_base_ids().empty());
}

TEST(MemoryStorage, JournalBaseIdsListsEveryBaseWithSomethingJournaled) {
    MemorySnapshotStorage store;
    ASSERT_TRUE(store.start_journal(77));
    ASSERT_TRUE(store.append_journal(bytes_of("a")));
    ASSERT_TRUE(store.start_journal(5));
    ASSERT_TRUE(store.append_journal(bytes_of("b")));
    ASSERT_TRUE(store.start_journal(9));
    ASSERT_TRUE(store.append_journal(bytes_of("c")));
    ASSERT_TRUE(store.discard_journal(9));
    ASSERT_TRUE(store.start_journal(1'000));
    EXPECT_EQ(store.journal_base_ids(), (std::vector<std::int64_t>{5, 77}));

    ASSERT_TRUE(store.truncate_journal_partition(5, 1, 0));
    EXPECT_EQ(store.journal_base_ids(), (std::vector<std::int64_t>{5, 77}));
}

TEST_F(DiskStorage, APartLargerThanASliceRoundTrips) {
    // Written a MiB at a time: several slices, exactly two, and two plus a byte come back whole.
    constexpr std::size_t kSlice = std::size_t{1} << 20U;
    std::int64_t id = 600;
    for (const std::size_t size : {kSlice + 1, 2 * kSlice, 3 * kSlice + 12'345}) {
        std::vector<std::byte> body(size);
        for (std::size_t i = 0; i < size; ++i) {
            body[i] = static_cast<std::byte>((i * 131U + i / kSlice) & 0xFFU);
        }
        ASSERT_TRUE(store_.store(id, 7, 8, SnapshotModule::MATCHING_ENGINE, 3, body)) << size;
        const auto back = store_.load(id, SnapshotModule::MATCHING_ENGINE, 3);
        ASSERT_TRUE(back.has_value()) << size;
        EXPECT_TRUE(*back == body) << size << ": the bytes came back different";
        EXPECT_EQ(std::filesystem::file_size(
                      store_.snapshot_path(id, SnapshotModule::MATCHING_ENGINE, 3)),
                  16U + size);
        EXPECT_EQ(store_.snapshot_bytes(id), std::optional<std::uint64_t>{16U + size});
        ++id;
    }
    for (const auto& entry : std::filesystem::directory_iterator{folder_.path()}) {
        EXPECT_NE(entry.path().extension(), ".tmp") << entry.path().string();
    }
}

} // namespace
} // namespace oeme::core
