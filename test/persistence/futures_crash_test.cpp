// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "support/futures_scenario.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <csignal>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

namespace oeme::core {
namespace {

namespace futures = oeme::test::futures;

constexpr std::int64_t kSnapshot = 9'700;

std::unique_ptr<PipelinedExchangeCore> futures_core(SnapshotStorage& storage) {
    auto made = std::make_unique<PipelinedExchangeCore>(futures::core_config(),
                                                        PipelineConfig{.ring_buffer_size = 1'024,
                                                                       .matching_shards = 2,
                                                                       .risk_shards = 2,
                                                                       .journaling_enabled = true,
                                                                       .group_commit = false,
                                                                       .msgs_in_group_limit = 64});
    made->set_storage(storage);
    EXPECT_EQ(made->add_symbol(futures::spec()), CommandResultCode::SUCCESS);
    return made;
}

template <typename Body>
bool killed_in_child(Body&& child) {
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
    return WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
}

struct Reference {
    futures::MarginState before;
    futures::MarginState at;
    futures::MarginState end;
};

Reference uninterrupted() {
    Reference out;
    MemorySnapshotStorage storage;
    EXPECT_TRUE(storage.start_journal(0));
    auto made = futures_core(storage);
    made->start();
    EXPECT_TRUE(futures::run(*made, futures::setup()));
    EXPECT_EQ(made->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(futures::run(*made, futures::before_liquidation()));
    out.before = futures::margin_state(*made);
    EXPECT_TRUE(futures::run(*made, {futures::liquidation()}));
    out.at = futures::margin_state(*made);
    EXPECT_TRUE(futures::run(*made, futures::after_liquidation()));
    out.end = futures::margin_state(*made);
    made->stop();
    EXPECT_FALSE(made->failed());
    return out;
}

void expect_the_story(const Reference& reference) {
    ASSERT_TRUE(reference.before.read && reference.at.read && reference.end.read);
    ASSERT_TRUE(reference.before.candidate(futures::kDebtor))
        << "the mark did not take 700 under its maintenance";
    ASSERT_EQ(reference.before.open_volume(futures::kDebtor), 10);
    ASSERT_LT(reference.at.open_volume(futures::kDebtor), 10) << "nothing was liquidated";
    ASSERT_GT(reference.at.open_volume(futures::kDebtor), 0) << "the liquidation was not partial";
    ASSERT_GT(reference.at.fund(), futures::kFund) << "no liquidation fee reached the fund";
    ASSERT_NE(reference.at.hashes, reference.before.hashes);
}

void crash(const std::filesystem::path& folder,
           bool snapshot_after_setup,
           const std::function<bool(const OrderCommand&)>& kill_at,
           bool send_the_liquidation) {
    FileSnapshotStorage storage{folder, "exch"};
    if (!storage.start_journal(0)) {
        ::_exit(4);
    }
    auto made = futures_core(storage);
    made->set_results_handler([&kill_at](const OrderCommand& cmd, const EventPoolView&) {
        if (kill_at(cmd)) {
            ::raise(SIGKILL);
        }
    });
    made->start();
    if (!futures::run(*made, futures::setup())) {
        ::_exit(7);
    }
    if (snapshot_after_setup && made->snapshot(kSnapshot, 1) != CommandResultCode::SUCCESS) {
        ::_exit(5);
    }
    if (!futures::run(*made, futures::before_liquidation())) {
        ::_exit(7);
    }
    if (!snapshot_after_setup && made->snapshot(kSnapshot, 1) != CommandResultCode::SUCCESS) {
        ::_exit(5);
    }
    if (send_the_liquidation) {
        static_cast<void>(futures::run(*made, {futures::liquidation()}));
    }
}

std::unique_ptr<PipelinedExchangeCore> recovered(SnapshotStorage& storage) {
    auto made = futures_core(storage);
    if (!made->recover(kSnapshot)) {
        return nullptr;
    }
    made->start();
    return made;
}

bool is_liquidation(const OrderCommand& cmd) {
    return cmd.command == OrderCommandType::LIQUIDATE;
}

TEST(FuturesPersistence, AProcessKilledAnsweringALiquidationRecoversItOnceFromTheJournal) {
    const Reference reference = uninterrupted();
    ASSERT_NO_FATAL_FAILURE(expect_the_story(reference));

    oeme::test::TempFolder folder{"futures_killed_liquidating"};
    ASSERT_TRUE(killed_in_child([&] { crash(folder.path(), true, is_liquidation, true); }));

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = recovered(storage);
    ASSERT_NE(core, nullptr);
    ASSERT_NO_FATAL_FAILURE(futures::expect_same(reference.at, futures::margin_state(*core),
                                                 "recovered after the liquidation"));
    ASSERT_TRUE(futures::run(*core, futures::after_liquidation()));
    ASSERT_NO_FATAL_FAILURE(
        futures::expect_same(reference.end, futures::margin_state(*core), "at the end"));
    core->stop();
    EXPECT_FALSE(core->failed());
}

TEST(FuturesPersistence, ASnapshotTakenWithOpenPositionsCarriesTheMarksAndTheFundAcrossAKill) {
    const Reference reference = uninterrupted();
    ASSERT_NO_FATAL_FAILURE(expect_the_story(reference));

    oeme::test::TempFolder folder{"futures_killed_after_snapshot"};
    ASSERT_TRUE(killed_in_child([&] { crash(folder.path(), false, is_liquidation, true); }));

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = recovered(storage);
    ASSERT_NE(core, nullptr);
    ASSERT_NO_FATAL_FAILURE(futures::expect_same(reference.at, futures::margin_state(*core),
                                                 "recovered after the liquidation"));
    ASSERT_TRUE(futures::run(*core, futures::after_liquidation()));
    ASSERT_NO_FATAL_FAILURE(
        futures::expect_same(reference.end, futures::margin_state(*core), "at the end"));
    core->stop();
    EXPECT_FALSE(core->failed());
}

TEST(FuturesPersistence, AProcessKilledBeforeItsLiquidationRecoversTheAccountStillOwedOne) {
    const Reference reference = uninterrupted();
    ASSERT_NO_FATAL_FAILURE(expect_the_story(reference));

    oeme::test::TempFolder folder{"futures_killed_at_the_mark"};
    const auto at_the_mark = [](const OrderCommand& cmd) {
        return cmd.command == OrderCommandType::SET_MARK_PRICE && cmd.price == 930;
    };
    ASSERT_TRUE(killed_in_child([&] { crash(folder.path(), true, at_the_mark, false); }));

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = recovered(storage);
    ASSERT_NE(core, nullptr);
    const futures::MarginState before = futures::margin_state(*core);
    ASSERT_NO_FATAL_FAILURE(
        futures::expect_same(reference.before, before, "recovered before the liquidation"));
    EXPECT_TRUE(before.candidate(futures::kDebtor)) << "the account owed a liquidation is not seen";

    ASSERT_TRUE(futures::run(*core, {futures::liquidation()}));
    ASSERT_NO_FATAL_FAILURE(futures::expect_same(reference.at, futures::margin_state(*core),
                                                 "liquidated after the recovery"));
    ASSERT_TRUE(futures::run(*core, futures::after_liquidation()));
    ASSERT_NO_FATAL_FAILURE(
        futures::expect_same(reference.end, futures::margin_state(*core), "at the end"));
    core->stop();
    EXPECT_FALSE(core->failed());
}

} // namespace
} // namespace oeme::core
