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

TEST(PersistenceFailures, ACoreWithNowhereToWriteRefusesToSnapshot) {
    PipelinedExchangeCore core{{}, {.ring_buffer_size = 256, .msgs_in_group_limit = 64}};
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);
    core.start();
    EXPECT_EQ(core.snapshot(1, 1), CommandResultCode::STATE_PERSIST_MATCHING_ENGINE_FAILED);
    core.stop();
}

TEST(PersistenceFailures, ASnapshotIdIsNeverWrittenTwice) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    auto core = make_core(storage, 1, 1);
    core->start();
    run(*core, setup_stream());
    ASSERT_EQ(core->snapshot(5'000, 1), CommandResultCode::SUCCESS);

    EXPECT_NE(core->snapshot(5'000, 2), CommandResultCode::SUCCESS);
    core->stop();
}

TEST(PersistenceFailures, RecoveryFromAnIdThatWasNeverWrittenFails) {
    MemorySnapshotStorage storage;
    auto core = make_core(storage, 1, 1);
    EXPECT_FALSE(core->recover(1'234));
}

TEST(PersistenceFailures, ACoreShapedDifferentlyRefusesTheFiles) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make_core(storage, 2, 4);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(6'000, 1), CommandResultCode::SUCCESS);
        core->stop();
    }

    auto wrong_shape = make_core(storage, 1, 2);
    EXPECT_FALSE(wrong_shape->recover(6'000));
}

constexpr std::int64_t kKillSnapshot = 9'500;

[[nodiscard]] bool is_trading(OrderCommandType type) noexcept {
    switch (type) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::TIME_TICK:
        return true;
    default:
        return false;
    }
}

std::size_t journaled_trading(const std::filesystem::path& folder, std::int64_t snapshot_id) {
    FileSnapshotStorage storage{folder, "exch"};
    const auto parts = storage.read_journal_parts(snapshot_id);
    std::size_t count = 0;
    if (!parts.has_value()) {
        return 0;
    }
    for (const std::vector<std::byte>& part : *parts) {
        static_cast<void>(read_journal(part, [&count](const OrderCommand& cmd, std::int64_t) {
            count += is_trading(cmd.command) ? 1U : 0U;
        }));
    }
    return count;
}

Observed after_prefix(const std::vector<OrderCommand>& trading, std::size_t count) {
    MemorySnapshotStorage storage;
    EXPECT_TRUE(storage.start_journal(0));
    auto core = make_core(storage, 2, 2);
    core->start();
    run(*core, setup_stream());
    run(*core, std::vector<OrderCommand>(trading.begin(),
                                         trading.begin() + static_cast<std::ptrdiff_t>(count)));
    core->stop();
    return observe(*core);
}

Observed after_two_runs(const std::vector<OrderCommand>& first,
                        std::size_t first_count,
                        const std::vector<OrderCommand>& second,
                        std::size_t second_count) {
    MemorySnapshotStorage storage;
    EXPECT_TRUE(storage.start_journal(0));
    auto core = make_core(storage, 2, 2);
    core->start();
    run(*core, setup_stream());
    run(*core, std::vector<OrderCommand>(first.begin(),
                                         first.begin() + static_cast<std::ptrdiff_t>(first_count)));
    core->stop();
    core->start();
    run(*core, std::vector<OrderCommand>(
                   second.begin(), second.begin() + static_cast<std::ptrdiff_t>(second_count)));
    core->stop();
    return observe(*core);
}

// In shared memory, so the parent reads it after the child is dead.
std::atomic<std::int64_t>* g_answered = nullptr;

void count_answers(PipelinedExchangeCore& core,
                   std::function<void(const OrderCommand&)> also = {}) {
    core.set_results_handler(
        [also = std::move(also)](const OrderCommand& cmd, const EventPoolView&) {
            if (also) {
                also(cmd);
            }
            if (is_trading(cmd.command)) {
                g_answered->fetch_add(1, std::memory_order_relaxed);
            }
        });
}

struct ChildEnd {
    std::int64_t answered = 0;
    bool killed = false;
};

template <typename Body>
ChildEnd in_child(Body&& child) {
    void* shared = ::mmap(nullptr, sizeof(std::atomic<std::int64_t>), PROT_READ | PROT_WRITE,
                          MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    EXPECT_NE(shared, MAP_FAILED);
    g_answered = new (shared) std::atomic<std::int64_t>{0};
    const pid_t pid = ::fork();
    if (pid == 0) {
        ::alarm(30);
        try {
            child();
        } catch (...) {
            ::_exit(6);
        }
        ::_exit(3);
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    ChildEnd end;
    end.answered = g_answered->load();
    end.killed = WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
    ::munmap(shared, sizeof(std::atomic<std::int64_t>));
    g_answered = nullptr;
    return end;
}

std::unique_ptr<PipelinedExchangeCore> child_core(
    FileSnapshotStorage& storage,
    std::function<void(const OrderCommand&)> also = {}) {
    if (!storage.start_journal(0)) {
        ::_exit(4);
    }
    auto core = make_core(storage, 2, 2);
    count_answers(*core, std::move(also));
    core->start();
    run(*core, setup_stream());
    if (core->snapshot(kKillSnapshot, 1) != CommandResultCode::SUCCESS) {
        ::_exit(5);
    }
    return core;
}

void kill_after(int delay_us) {
    std::this_thread::sleep_for(std::chrono::microseconds{delay_us});
    ::raise(SIGKILL);
}

TEST(Persistence, AProcessKilledMidStreamRecoversAPrefixWithEveryAnsweredCommand) {
    const std::vector<OrderCommand> trading = trading_stream(0x7051, 4'000, 1);
    std::size_t cut_short = 0;
    for (const int delay_us : {0, 300, 1'500}) {
        oeme::test::TempFolder folder{"killed"};
        const ChildEnd end = in_child([&] {
            FileSnapshotStorage storage{folder.path(), "exch"};
            auto core = child_core(storage);
            testing::PipelinedFeed feed{*core};
            for (const OrderCommand& cmd : trading) {
                static_cast<void>(feed.send(cmd));
            }
            kill_after(delay_us);
        });
        ASSERT_TRUE(end.killed) << "delay " << delay_us;

        const std::size_t journaled = journaled_trading(folder.path(), kKillSnapshot);
        std::cout << "  killed " << delay_us << " us after sending: " << end.answered
                  << " answered, " << journaled << " of " << trading.size() << " journaled\n";
        EXPECT_GE(journaled, static_cast<std::size_t>(end.answered))
            << "an answered command was lost";
        ASSERT_LE(journaled, trading.size());
        cut_short += journaled < trading.size() ? 1U : 0U;

        FileSnapshotStorage storage{folder.path(), "exch"};
        auto recovered = make_core(storage, 2, 2);
        ASSERT_TRUE(recovered->recover(kKillSnapshot)) << "delay " << delay_us;
        ASSERT_NO_FATAL_FAILURE(expect_same(after_prefix(trading, journaled), observe(*recovered),
                                            "killed after " + std::to_string(delay_us) + " us, "
                                                + std::to_string(journaled) + " journaled"));
    }
    EXPECT_GT(cut_short, 0U)
        << "every kill came after the stream was done: no crash mid-stream was tested";
}

TEST(Persistence, ACommandProcessedButNeverAnsweredIsInTheRecoveredCore) {
    const std::vector<OrderCommand> trading = trading_stream(0x7052, 1'500, 1);
    std::size_t victim = 900;
    while (trading[victim].command != OrderCommandType::PLACE_ORDER) {
        ++victim;
    }
    const std::int64_t victim_id = trading[victim].order_id;

    oeme::test::TempFolder folder{"unanswered"};
    const ChildEnd end = in_child([&] {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = child_core(storage, [victim_id](const OrderCommand& cmd) {
            if (cmd.command == OrderCommandType::PLACE_ORDER && cmd.order_id == victim_id) {
                ::raise(SIGKILL);
            }
        });
        run(*core, trading);
    });
    ASSERT_TRUE(end.killed);
    EXPECT_EQ(end.answered, static_cast<std::int64_t>(victim))
        << "answered up to the one before it";

    const std::size_t journaled = journaled_trading(folder.path(), kKillSnapshot);
    EXPECT_GT(journaled, victim) << "the unanswered command is not in the journal";

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto recovered = make_core(storage, 2, 2);
    ASSERT_TRUE(recovered->recover(kKillSnapshot));
    ASSERT_NO_FATAL_FAILURE(
        expect_same(after_prefix(trading, journaled), observe(*recovered), "unanswered"));
}

TEST(Persistence, AProcessKilledWhileTakingASnapshotRecoversFromTheOneBefore) {
    constexpr std::int64_t kSecond = 9'600;
    const std::vector<OrderCommand> trading = trading_stream(0x7054, 2'000, 1);
    int refused = 0;
    int whole = 0;
    for (const int delay_us : {0, 50, 100, 200, 400, 800, 1'500}) {
        oeme::test::TempFolder folder{"snapkill"};
        const ChildEnd end = in_child([&] {
            FileSnapshotStorage storage{folder.path(), "exch"};
            auto core = child_core(storage);
            run(*core, trading);
            std::thread killer{[delay_us] { kill_after(delay_us); }};
            static_cast<void>(core->snapshot(kSecond, 2));
            killer.join();
        });
        ASSERT_TRUE(end.killed);
        ASSERT_EQ(journaled_trading(folder.path(), kKillSnapshot), trading.size());
        const Observed expected = after_prefix(trading, trading.size());
        {
            FileSnapshotStorage storage{folder.path(), "exch"};
            auto recovered = make_core(storage, 2, 2);
            ASSERT_TRUE(recovered->recover(kKillSnapshot)) << "delay " << delay_us;
            ASSERT_NO_FATAL_FAILURE(
                expect_same(expected, observe(*recovered), "from the snapshot before"));
        }
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto second = make_core(storage, 2, 2);
        if (second->recover(kSecond)) {
            ++whole;
            ASSERT_NO_FATAL_FAILURE(
                expect_same(expected, observe(*second), "from the snapshot being taken"));
        } else {
            ++refused;
        }
    }
    std::cout << "  snapshot being taken when killed: " << refused << " refused, " << whole
              << " whole\n";
}

TEST(Persistence, ARecoveredCoreKilledAgainRecoversBothRuns) {
    const std::vector<OrderCommand> first = trading_stream(0x7053, 3'000, 1);
    const std::vector<OrderCommand> second = trading_stream(0x7055, 3'000, 500'000);
    oeme::test::TempFolder folder{"rerecover"};
    const ChildEnd one = in_child([&] {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = child_core(storage);
        testing::PipelinedFeed feed{*core};
        for (const OrderCommand& cmd : first) {
            static_cast<void>(feed.send(cmd));
        }
        kill_after(200);
    });
    ASSERT_TRUE(one.killed);
    const std::size_t first_journaled = journaled_trading(folder.path(), kKillSnapshot);
    ASSERT_GE(first_journaled, static_cast<std::size_t>(one.answered));

    const ChildEnd two = in_child([&] {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 2, 2);
        count_answers(*core);
        if (!core->recover(kKillSnapshot)) {
            ::_exit(7);
        }
        core->start();
        testing::PipelinedFeed feed{*core};
        for (const OrderCommand& cmd : second) {
            static_cast<void>(feed.send(cmd));
        }
        kill_after(300);
    });
    ASSERT_TRUE(two.killed) << "the second run did not recover (exit 7) or was not killed";
    const std::size_t all = journaled_trading(folder.path(), kKillSnapshot);
    ASSERT_GE(all, first_journaled);
    const std::size_t second_journaled = all - first_journaled;
    EXPECT_GE(second_journaled, static_cast<std::size_t>(two.answered))
        << "an answered command was lost";
    std::cout << "  first run " << first_journaled << " of " << first.size()
              << " journaled; second " << second_journaled << " of " << second.size() << ", "
              << two.answered << " answered\n";

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto recovered = make_core(storage, 2, 2);
    ASSERT_TRUE(recovered->recover(kKillSnapshot));
    ASSERT_NO_FATAL_FAILURE(
        expect_same(after_two_runs(first, first_journaled, second, second_journaled),
                    observe(*recovered), "after both runs"));
}

class PowerCut final : public JournalObserver {
public:
    struct Taken {
        std::filesystem::path folder;
        std::int64_t answered = 0;
        std::uint64_t unsynced_kept = 0;
        std::uint64_t unsynced = 0;
    };

    PowerCut(const std::filesystem::path& live,
             const std::filesystem::path& into,
             std::atomic<std::int64_t>& answered)
        : live_{live}, into_{into}, answered_{answered} {}

    void arm() noexcept { armed_.store(true); }
    void disarm() noexcept { armed_.store(false); }
    [[nodiscard]] const std::vector<Taken>& taken() const noexcept { return taken_; }

    void before_sync(const std::filesystem::path& file,
                     std::uint64_t synced,
                     std::uint64_t written) override {
        if (!armed_.load() || ++blocks_ % kEvery != 0) {
            return;
        }
        // Read before the copy: what is answered was synced first, so the copy keeps it.
        const std::int64_t answered = answered_.load();
        const std::uint64_t unsynced = written - synced;
        std::vector<std::uint64_t> tails{0, 1, unsynced / 2, unsynced - 1, unsynced};
        std::sort(tails.begin(), tails.end());
        tails.erase(std::unique(tails.begin(), tails.end()), tails.end());
        for (const std::uint64_t tail : tails) {
            if (tail > unsynced || taken_.size() >= kMost) {
                continue;
            }
            const std::filesystem::path to = into_ / std::to_string(taken_.size());
            std::filesystem::create_directories(to);
            for (const auto& entry : std::filesystem::directory_iterator{live_}) {
                if (entry.is_regular_file()) {
                    std::filesystem::copy_file(entry.path(), to / entry.path().filename());
                }
            }
            std::filesystem::resize_file(to / file.filename(), synced + tail);
            taken_.push_back({to, answered, tail, unsynced});
        }
    }

private:
    static constexpr std::uint64_t kEvery = 1;
    static constexpr std::size_t kMost = 600;
    std::filesystem::path live_;
    std::filesystem::path into_;
    std::atomic<std::int64_t>& answered_;
    std::atomic<bool> armed_{false};
    std::uint64_t blocks_ = 0;
    std::vector<Taken> taken_;
};

void power_cut_holds_every_answer(bool group_commit, std::size_t compressors = 0) {
    const std::vector<OrderCommand> trading = trading_stream(0x90E4, 4'000, 1);
    oeme::test::TempFolder live{"powercut"};
    oeme::test::TempFolder states{"powercut-states"};
    std::atomic<std::int64_t> answered{0};
    PowerCut cut{live.path(), states.path(), answered};

    {
        FileSnapshotStorage storage{live.path(), "exch"};
        storage.set_journal_observer(&cut);
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 2, 2, group_commit, compressors);
        core->set_results_handler([&answered](const OrderCommand& cmd, const EventPoolView&) {
            if (is_trading(cmd.command)) {
                answered.fetch_add(1, std::memory_order_relaxed);
            }
        });
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kKillSnapshot, 1), CommandResultCode::SUCCESS);
        cut.arm();
        testing::PipelinedFeed feed{*core};
        std::int64_t last = -1;
        std::size_t sent = 0;
        for (const OrderCommand& cmd : trading) {
            last = feed.send(cmd);
            if (++sent % 37 == 0) {
                ASSERT_TRUE(core->await(last));
            }
        }
        ASSERT_TRUE(core->await(last));
        cut.disarm();
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    ASSERT_GT(cut.taken().size(), 40U) << "too few cuts were taken to say anything";
    std::map<std::size_t, Observed> reference;
    std::size_t torn = 0;
    std::size_t fewer_than_written = 0;
    for (const PowerCut::Taken& state : cut.taken()) {
        const std::size_t journaled = journaled_trading(state.folder, kKillSnapshot);
        EXPECT_GE(journaled, static_cast<std::size_t>(state.answered))
            << state.folder << ": an answered command did not survive (kept " << state.unsynced_kept
            << " of " << state.unsynced << " unsynced bytes)";
        ASSERT_LE(journaled, trading.size());
        torn += state.unsynced_kept != 0 && state.unsynced_kept != state.unsynced ? 1U : 0U;
        fewer_than_written += state.unsynced_kept < state.unsynced ? 1U : 0U;

        FileSnapshotStorage storage{state.folder, "exch"};
        auto recovered = make_core(storage, 2, 2);
        ASSERT_TRUE(recovered->recover(kKillSnapshot))
            << state.folder << ": the core would not recover from a cut";
        if (reference.find(journaled) == reference.end()) {
            reference.emplace(journaled, after_prefix(trading, journaled));
        }
        ASSERT_NO_FATAL_FAILURE(
            expect_same(reference.at(journaled), observe(*recovered),
                        "cut with " + std::to_string(journaled) + " journaled"));
    }
    EXPECT_GT(torn, 0U) << "no cut fell inside a block";
    EXPECT_GT(fewer_than_written, 0U);
    std::cout << "  " << cut.taken().size() << " cuts, " << torn << " inside a block, "
              << reference.size() << " distinct prefixes recovered\n";
}

TEST(Persistence, APowerCutAtAnyPointKeepsEveryAnsweredCommand) {
    power_cut_holds_every_answer(false);
}

TEST(Persistence, APowerCutKeepsEveryAnsweredCommandUnderGroupCommitToo) {
    power_cut_holds_every_answer(true);
}

TEST(Persistence, APowerCutKeepsEveryAnsweredCommandWithTheJournalCompressedOnThreeThreads) {
    power_cut_holds_every_answer(true, 3);
}

class SyncRecorder final : public JournalObserver {
public:
    std::function<void()> during;
    std::vector<std::pair<std::uint64_t, std::uint64_t>> calls;

    void before_sync(const std::filesystem::path&,
                     std::uint64_t synced,
                     std::uint64_t written) override {
        calls.emplace_back(synced, written);
        if (during) {
            const std::function<void()> once = std::move(during);
            during = nullptr;
            once();
        }
    }
};

TEST(Persistence, ASyncCoversWhatWasWrittenWhenItStartedAndNoMore) {
    oeme::test::TempFolder folder{"sync-split"};
    FileSnapshotStorage storage{folder.path(), "exch"};
    SyncRecorder recorder;
    storage.set_journal_observer(&recorder);
    ASSERT_TRUE(storage.start_journal(0));
    const std::vector<std::byte> first(100, std::byte{1});
    const std::vector<std::byte> second(50, std::byte{2});
    ASSERT_TRUE(storage.append_journal_unsynced(first));
    recorder.during = [&] {
        std::thread writer{[&] { EXPECT_TRUE(storage.append_journal_unsynced(second)); }};
        writer.join();
    };
    ASSERT_TRUE(storage.sync_journal());
    ASSERT_TRUE(storage.sync_journal()) << "the block written during the first sync was not synced";
    ASSERT_EQ(recorder.calls.size(), 2U)
        << "the block written during the first sync was called clean";
    using Call = std::pair<std::uint64_t, std::uint64_t>;
    EXPECT_EQ(recorder.calls[0], (Call{0, 100}));
    EXPECT_EQ(recorder.calls[1], (Call{100, 150}))
        << "a block written during a sync was called synced by it";
    ASSERT_TRUE(storage.sync_journal());
    EXPECT_EQ(recorder.calls.size(), 2U);
    const std::optional<std::vector<std::byte>> journal = storage.read_journal(0);
    ASSERT_TRUE(journal.has_value());
    EXPECT_EQ(journal->size(), 150U);
}

// A failed sync ends the journal: Linux would let a later sync succeed over the dropped pages.
class FailingSync final : public JournalObserver {
public:
    std::function<void()> during;
    void before_sync(const std::filesystem::path&, std::uint64_t, std::uint64_t) override {
        if (during) {
            const std::function<void()> once = std::move(during);
            during = nullptr;
            once();
        }
    }
    int fail_sync() override { return EIO; }
};

TEST(Persistence, AFailedSyncEndsTheJournalAndNothingIsWrittenOrSyncedAfterIt) {
    oeme::test::TempFolder folder{"sync-fails"};
    FileSnapshotStorage storage{folder.path(), "exch"};
    FailingSync observer;
    storage.set_journal_observer(&observer);
    ASSERT_TRUE(storage.start_journal(0));
    const std::vector<std::byte> block(64, std::byte{3});
    ASSERT_TRUE(storage.append_journal_unsynced(block));
    observer.during = [&] {
        std::thread writer{[&] { EXPECT_TRUE(storage.append_journal_unsynced(block)); }};
        writer.join();
    };
    EXPECT_FALSE(storage.sync_journal());
    EXPECT_EQ(storage.journal_error(), std::make_error_code(std::errc::io_error));

    storage.set_journal_observer(nullptr);
    EXPECT_FALSE(storage.append_journal_unsynced(block))
        << "the file was opened again after its sync failed";
    EXPECT_FALSE(storage.sync_journal());
    EXPECT_FALSE(storage.append_journal(block));
    EXPECT_FALSE(storage.start_journal(1));
}

TEST(Persistence, AJournalFoundInTheFolderIsSyncedPartitionByPartition) {
    oeme::test::TempFolder folder{"sync-found"};
    {
        FileSnapshotStorage writer{folder.path(), "exch"};
        writer.set_max_journal_file_size(50);
        ASSERT_TRUE(writer.start_journal(7));
        const std::vector<std::byte> block(80, std::byte{3});
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(writer.append_journal_unsynced(block));
        }
    }
    FileSnapshotStorage storage{folder.path(), "exch"};
    ASSERT_EQ(storage.journal_partitions(7).size(), 3U);
    SyncRecorder recorder;
    storage.set_journal_observer(&recorder);
    ASSERT_TRUE(storage.sync_journal_parts(7));
    using Call = std::pair<std::uint64_t, std::uint64_t>;
    EXPECT_EQ(recorder.calls, (std::vector<Call>{{0, 80}, {0, 80}, {0, 80}}));
    recorder.calls.clear();
    ASSERT_TRUE(storage.sync_journal_parts(8)) << "a base with no journal has nothing to sync";
    EXPECT_TRUE(recorder.calls.empty());

    FailingSync failing;
    storage.set_journal_observer(&failing);
    EXPECT_FALSE(storage.sync_journal_parts(7));
    EXPECT_EQ(storage.journal_error(), std::error_code(EIO, std::generic_category()));
}

} // namespace
} // namespace oeme::core
