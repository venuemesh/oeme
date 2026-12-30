// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/node/stall_watch.hpp"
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

TEST(Retention, TheStandbyKeepsItsNewestSnapshotsAndTheJournalTheyNeed) {
    oeme::test::TempFolder standby_folder{"retain_standby"};
    oeme::test::TempFolder primary_folder{"retain_primary"};
    MemoryEndpoint endpoint;
    FileSnapshotStorage primary_journal{primary_folder.path(), "primary"};
    primary_journal.set_max_journal_file_size(8 * 1024);
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2});
    FileSnapshotStorage store{standby_folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    ASSERT_TRUE(store.start_journal(0));
    const std::vector<std::byte> junk(8, std::byte{0x5A});
    ASSERT_TRUE(store.store(1, 1, 0, SnapshotModule::RISK_ENGINE, 0, junk));
    auto core = make_standby_core(Shape{1, 2});
    ManualClock clock;
    StandbyReplica standby{
        *core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 2, .clock = &clock}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    for (int i = 0; i < 8; ++i) {
        clock.advance(1h);
        const std::int64_t sent =
            send_all(*primary, feed,
                     trading_stream(150 + static_cast<std::uint64_t>(i), 800, 1'000 + 100'000 * i));
        ASSERT_TRUE(primary->await(sent));
        wait_until([&] { return standby.applied() >= sent; });
    }
    wait_until([&] { return primary->replicator()->counters().partitions_dropped > 0; });
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    const auto expected = primary->state_hash_stopped().hashes;

    const StandbyReplica::Counters c = standby.counters();
    EXPECT_GT(c.snapshots, 2U);
    EXPECT_EQ(c.snapshots_dropped, c.snapshots - 2);
    EXPECT_GT(c.partitions_dropped, 0U);
    const std::vector<std::int64_t> kept = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    ASSERT_EQ(kept.size(), 2U);
    EXPECT_TRUE(store.snapshot_ids(SnapshotModule::RISK_ENGINE, 0) == kept)
        << "parts of a dropped snapshot left";
    EXPECT_GT(primary->replicator()->counters().partitions_dropped, 0U);

    for (const std::int64_t id : kept) {
        auto from = make_standby_core(Shape{1, 2});
        ASSERT_TRUE(from->recover_stopped(store, id).has_value()) << id;
        ASSERT_TRUE(from->replay_journal_after(store, 0)) << id;
        from->settle_replay();
        EXPECT_EQ(from->state_hash_stopped().hashes, expected) << id;
    }
    const std::vector<std::int32_t> partitions = primary_journal.journal_partitions(0);
    ASSERT_FALSE(partitions.empty());
    EXPECT_NE(partitions.front(), 1) << "the primary let nothing go";
    const std::optional<std::int64_t> first =
        journal_first_record(primary_journal, 0, partitions.front());
    ASSERT_TRUE(first.has_value());
    EXPECT_LE(*first, kept.front() + 1) << "the primary let go of what the oldest snapshot needs";
}

TEST(Retention, APrimaryWithASnapshotOfItsOwnKeepsTheJournalItRecoversFrom) {
    oeme::test::TempFolder standby_folder{"retain_own_standby"};
    oeme::test::TempFolder primary_folder{"retain_own_primary"};
    MemoryEndpoint endpoint;
    FileSnapshotStorage primary_journal{primary_folder.path(), "primary"};
    primary_journal.set_max_journal_file_size(8 * 1024);
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 2});
    FileSnapshotStorage store{standby_folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    ASSERT_TRUE(store.start_journal(0));
    auto core = make_standby_core(Shape{1, 2});
    ManualClock clock;
    StandbyReplica standby{
        *core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 1, .clock = &clock}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_EQ(primary->snapshot(1, 0), CommandResultCode::SUCCESS);
    for (int i = 0; i < 8; ++i) {
        clock.advance(1h);
        const std::int64_t sent =
            send_all(*primary, feed,
                     trading_stream(250 + static_cast<std::uint64_t>(i), 800, 1'000 + 100'000 * i));
        ASSERT_TRUE(primary->await(sent));
        wait_until([&] { return standby.applied() >= sent; });
    }
    clock.advance(1h);
    const std::int64_t last = send_all(*primary, feed, trading_stream(299, 100, 900'000));
    ASSERT_TRUE(primary->await(last));
    wait_until([&] { return primary->replicator()->counters().retains >= 8; });
    EXPECT_GE(primary->replicator()->counters().retains, 8U);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_GT(standby.counters().partitions_dropped, 0U) << "the standby let nothing go itself";
    const auto expected = primary->state_hash_stopped().hashes;

    EXPECT_EQ(primary->replicator()->counters().partitions_dropped, 0U);
    const std::vector<std::int32_t> partitions = primary_journal.journal_partitions(1);
    ASSERT_GT(partitions.size(), 1U);
    EXPECT_EQ(partitions.front(), 1) << "the primary let go of the front of its own base";
    FileSnapshotStorage again{primary_folder.path(), "primary"};
    auto recovered = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                             .matching_shards = 2,
                                             .risk_shards = 1,
                                             .journaling_enabled = true});
    recovered->set_storage(again);
    add_symbols(*recovered);
    ASSERT_TRUE(recovered->recover(1)) << "the primary cannot recover from its own snapshot";
    EXPECT_EQ(recovered->state_hash_stopped().hashes, expected);
}

TEST(Retention, NothingIsLetGoWhenEverythingIsKept) {
    oeme::test::TempFolder folder{"retain_all"};
    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{1, 1});
    ASSERT_TRUE(store.start_journal(0));
    auto core = make_standby_core(Shape{1, 1});
    ManualClock clock;
    StandbyReplica standby{
        *core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    for (int i = 0; i < 4; ++i) {
        clock.advance(1h);
        const std::int64_t sent =
            send_all(*primary, feed,
                     trading_stream(170 + static_cast<std::uint64_t>(i), 800, 1'000 + 100'000 * i));
        ASSERT_TRUE(primary->await(sent));
        wait_until([&] { return standby.applied() >= sent; });
    }
    primary->stop();
    standby.stop();
    EXPECT_EQ(standby.counters().snapshots_dropped, 0U);
    EXPECT_EQ(standby.counters().partitions_dropped, 0U);
    EXPECT_EQ(store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0).size(),
              standby.counters().snapshots);
    EXPECT_EQ(store.journal_partitions(0).front(), 1);
}

TEST(Retention, APartitionGoesOnlyWhenTheNextBeginsByTheSequenceAfter) {
    oeme::test::TempFolder folder{"retain_rule"};
    FileSnapshotStorage store{folder.path(), "standby"};
    store.set_max_journal_file_size(8 * 1024);
    static_cast<void>(run_with_snapshots(store, Shape{1, 1}, 3'000, 180));
    const std::vector<std::int32_t> partitions = store.journal_partitions(0);
    ASSERT_GE(partitions.size(), 4U);
    const std::optional<std::int64_t> third = journal_first_record(store, 0, partitions[2]);
    ASSERT_TRUE(third.has_value());
    EXPECT_EQ(drop_journal_before(store, 0, *third - 2), 1U);
    EXPECT_EQ(store.journal_partitions(0).front(), partitions[1]);
    EXPECT_EQ(drop_journal_before(store, 0, *third - 1), 1U);
    EXPECT_EQ(store.journal_partitions(0).front(), partitions[2]);
    EXPECT_LT(drop_journal_before(store, 0, std::numeric_limits<std::int64_t>::max() - 1),
              partitions.size());
    EXPECT_EQ(store.journal_partitions(0).size(), 1U);
    EXPECT_FALSE(store.drop_journal_partition(0, store.journal_partitions(0).back()));
    EXPECT_EQ(store.journal_partitions(0).size(), 1U);
}

std::unique_ptr<PipelinedExchangeCore> make_promotable(Shape shape,
                                                       std::uint64_t epoch,
                                                       Replicator::Config::OnLoss on_loss) {
    auto core = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                             .matching_shards = shape.matching,
                                             .risk_shards = shape.risk,
                                             .journaling_enabled = true,
                                             .replication = true,
                                             .replica_on_loss = on_loss,
                                             .replica_loss_timeout = 50ms,
                                             .replica_epoch = epoch,
                                             .msgs_in_group_limit = 64});
    add_symbols(*core);
    return core;
}

using Identity = std::pair<std::int32_t, std::int64_t>;

struct Answered {
    Identity identity;
    CommandResultCode code;
};

void journaled(SnapshotStorage& store,
               std::size_t run,
               std::map<Identity, std::pair<std::size_t, std::int64_t>>& into,
               std::size_t& twice) {
    const auto parts = store.read_journal_parts(0);
    ASSERT_TRUE(parts.has_value());
    for (const std::vector<std::byte>& part : *parts) {
        const JournalEnd end =
            read_journal(part, [&](const OrderCommand& cmd, std::int64_t sequence) {
                if (cmd.client_seq < 1) {
                    return;
                }
                const auto [at, added] = into.emplace(Identity{cmd.session_id, cmd.client_seq},
                                                      std::pair{run, sequence});
                if (!added && at->second != std::pair{run, sequence}) {
                    ++twice;
                }
            });
        ASSERT_TRUE(end == JournalEnd::CLEAN || end == JournalEnd::TORN_TAIL);
    }
}

void failover_once(std::uint64_t seed, Shape shape) {
    std::mt19937_64 rng{seed};
    MemoryEndpoint first;
    MemoryEndpoint second;
    MemorySnapshotStorage primary_journal;
    MemorySnapshotStorage standby_journal;
    MemorySnapshotStorage next_journal;
    ASSERT_TRUE(primary_journal.start_journal(0));
    ASSERT_TRUE(standby_journal.start_journal(0));
    auto primary = make_promotable(shape, 1, Replicator::Config::OnLoss::WAIT);
    primary->set_storage(primary_journal);
    primary->set_replication(first);
    auto standby_core = make_promotable(shape, 2, Replicator::Config::OnLoss::DEGRADE);
    StandbyReplica standby{
        *standby_core, &standby_journal,
        StandbyReplica::Config{
            .epoch = 1, .snapshot_every = std::chrono::milliseconds{rng() % 2 == 0 ? 0 : 2}}};
    standby.start(first.connect());

    std::mutex mutex;
    std::vector<Answered> answered;
    std::atomic<bool> dead{false};
    primary->set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.client_seq < 1 || dead.load()) {
            return;
        }
        const std::lock_guard lock{mutex};
        answered.push_back({{cmd.session_id, cmd.client_seq}, cmd.result_code});
    });
    primary->start();
    std::int64_t last = -1;
    for (const OrderCommand& cmd : setup_stream()) {
        last = primary->submit_service(cmd);
    }
    ASSERT_TRUE(primary->await(last));

    std::vector<OrderCommand> commands;
    std::array<std::int64_t, 4> next{1, 1, 1, 1};
    for (OrderCommand cmd : trading_stream(seed, 1'200, 1'000)) {
        if (cmd.command == OrderCommandType::TIME_TICK) {
            continue;
        }
        const std::size_t session = commands.size() % next.size();
        cmd.session_id = static_cast<std::int32_t>(session + 1);
        cmd.client_seq = next[session]++;
        commands.push_back(cmd);
    }
    const std::size_t killed_at = rng() % commands.size();
    for (std::size_t i = 0; i < killed_at; ++i) {
        ASSERT_NE(primary->submit_client(commands[i]), PipelinedExchangeCore::kRefused);
    }
    std::this_thread::sleep_for(std::chrono::microseconds{rng() % 3'000});
    dead.store(true);
    std::vector<Answered> before;
    {
        const std::lock_guard lock{mutex};
        before = answered;
    }
    standby.stop();
    ASSERT_FALSE(standby.failed()) << standby.failure();
    primary->stop();

    ASSERT_TRUE(standby_core->begin_run(next_journal, 1'700'000'000'000));
    ASSERT_TRUE(next_journal.start_journal(0));
    EXPECT_EQ(standby_core->replayed(), -1);
    standby_core->set_storage(next_journal);
    standby_core->set_replication(second);
    std::vector<Answered> after;
    standby_core->set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.client_seq >= 1) {
            const std::lock_guard lock{mutex};
            after.push_back({{cmd.session_id, cmd.client_seq}, cmd.result_code});
        }
    });
    standby_core->start();

    std::set<Identity> seen;
    std::map<Identity, CommandResultCode> first_answer;
    for (const Answered& a : before) {
        seen.insert(a.identity);
        first_answer.emplace(a.identity, a.code);
    }
    std::vector<const OrderCommand*> resend;
    for (int i = 0; i < 6 && !before.empty(); ++i) {
        const Identity pick = before[rng() % before.size()].identity;
        for (std::size_t j = 0; j < killed_at; ++j) {
            if (Identity{commands[j].session_id, commands[j].client_seq} == pick) {
                resend.push_back(&commands[j]);
            }
        }
    }
    std::set<Identity> unsure;
    for (const OrderCommand* cmd : resend) {
        unsure.emplace(cmd->session_id, cmd->client_seq);
    }
    for (std::size_t i = 0; i < commands.size(); ++i) {
        if (i >= killed_at || !seen.contains({commands[i].session_id, commands[i].client_seq})) {
            resend.push_back(&commands[i]);
        }
    }
    last = -1;
    for (const OrderCommand* cmd : resend) {
        last = standby_core->submit_client(*cmd);
        ASSERT_NE(last, PipelinedExchangeCore::kRefused);
    }
    ASSERT_TRUE(standby_core->await(last));
    standby_core->stop();
    ASSERT_FALSE(standby_core->failed()) << standby_core->failure().what;

    std::map<Identity, std::pair<std::size_t, std::int64_t>> in_journals;
    std::size_t twice = 0;
    journaled(standby_journal, 0, in_journals, twice);
    journaled(next_journal, 1, in_journals, twice);
    EXPECT_EQ(twice, 0U) << "seed " << seed << ": a command ran twice";
    for (const Answered& a : before) {
        EXPECT_TRUE(in_journals.contains(a.identity))
            << "seed " << seed << ": session " << a.identity.first << " command "
            << a.identity.second << " was answered and is lost";
    }
    std::set<Identity> answered_ever = seen;
    for (const Answered& a : after) {
        answered_ever.insert(a.identity);
        const auto first_seen = first_answer.find(a.identity);
        if (unsure.contains(a.identity) && first_seen != first_answer.end()
            && a.code != CommandResultCode::SESSION_DUPLICATE_OUTCOME_UNKNOWN) {
            EXPECT_EQ(a.code, first_seen->second) << "seed " << seed;
        }
    }
    for (const OrderCommand& cmd : commands) {
        EXPECT_TRUE(answered_ever.contains({cmd.session_id, cmd.client_seq}))
            << "seed " << seed << ": session " << cmd.session_id << " command " << cmd.client_seq
            << " never answered";
        EXPECT_TRUE(in_journals.contains({cmd.session_id, cmd.client_seq}))
            << "seed " << seed << ": session " << cmd.session_id << " command " << cmd.client_seq
            << " never ran";
    }
    EXPECT_EQ(in_journals.size(), commands.size()) << "seed " << seed;
}

TEST(Failover, APromotedStandbyLosesNoAnsweredCommandAndRunsNoneTwice) {
    const char* runs_text = std::getenv("FAILOVER_RUNS");
    const int runs = runs_text != nullptr ? std::atoi(runs_text) : 12;
    for (int run = 0; run < runs; ++run) {
        failover_once(0xFA110 + static_cast<std::uint64_t>(run),
                      run % 3 == 2 ? Shape{2, 2} : Shape{1, 1});
        if (::testing::Test::HasFailure()) {
            break;
        }
    }
}

TEST(Failover, ANewStandbyOfThePromotedComesBackFromTheRunsFirstSnapshot) {
    oeme::test::TempFolder run_folder{"promoted_run"};
    oeme::test::TempFolder copy_folder{"promoted_copy"};
    MemoryEndpoint first;
    MemoryEndpoint second;
    MemorySnapshotStorage primary_journal;
    MemorySnapshotStorage standby_journal;
    ASSERT_TRUE(primary_journal.start_journal(0));
    ASSERT_TRUE(standby_journal.start_journal(0));
    auto primary = make_promotable(Shape{1, 2}, 1, Replicator::Config::OnLoss::WAIT);
    primary->set_storage(primary_journal);
    primary->set_replication(first);
    auto promoted = make_promotable(Shape{1, 2}, 9, Replicator::Config::OnLoss::WAIT);
    StandbyReplica standby{*promoted, &standby_journal, StandbyReplica::Config{.epoch = 1}};
    standby.start(first.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(61, 4'000, 1'000))));
    const std::optional<StateHashReport> last_seen = primary->state_hash_report();
    ASSERT_TRUE(last_seen.has_value());
    standby.stop();
    primary->stop();

    FileSnapshotStorage run{run_folder.path(), "standby"};
    ASSERT_TRUE(promoted->begin_run(run, 1'700'000'000'000));
    ASSERT_EQ(run.snapshot_ids(SnapshotModule::DESCRIPTOR, 0), std::vector<std::int64_t>{0});
    const auto descriptor = PipelinedExchangeCore::read_descriptor(run, 0);
    ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(descriptor->sequence, -1) << "the run's first snapshot holds nothing of the run";
    EXPECT_EQ(descriptor->hash.hashes, last_seen->hashes);
    ASSERT_TRUE(run.start_journal(0));
    promoted->set_storage(run);
    promoted->set_replication(second);
    promoted->set_epoch(2);
    for (const auto& entry : std::filesystem::directory_iterator{run_folder.path()}) {
        if (entry.path().filename().string().find("journal") == std::string::npos) {
            std::filesystem::copy_file(entry.path(), copy_folder.path() / entry.path().filename());
        }
    }
    FileSnapshotStorage copy{copy_folder.path(), "standby"};
    auto rejoined = make_standby_core(Shape{1, 2});
    const std::optional<std::int64_t> held = StandbyReplica::restore(*rejoined, copy, 0);
    ASSERT_EQ(held, std::optional<std::int64_t>{-1});
    ASSERT_TRUE(copy.start_journal(0));
    StandbyReplica follower{*rejoined, &copy, StandbyReplica::Config{.epoch = 2}, *held};
    follower.start(second.connect());
    promoted->start();
    testing::PipelinedFeed again{*promoted};
    ASSERT_TRUE(promoted->await(send_all(*promoted, again, trading_stream(62, 3'000, 900'000))));
    promoted->stop();
    follower.stop();
    ASSERT_FALSE(promoted->failed()) << promoted->failure().what;
    ASSERT_FALSE(follower.failed()) << follower.failure();
    rejoined->settle_replay();
    EXPECT_EQ(rejoined->state_hash_stopped().hashes, promoted->state_hash_stopped().hashes);
}

TEST(Failover, APromotionCutShortIsTriedAgainInTheSameStore) {
    MemorySnapshotStorage run;
    const std::array<std::byte, 3> junk{std::byte{1}, std::byte{2}, std::byte{3}};
    ASSERT_TRUE(run.store(0, -1, 0, SnapshotModule::RISK_ENGINE, 0, junk));
    auto promoted = make_promotable(Shape{1, 1}, 2, Replicator::Config::OnLoss::WAIT);
    ASSERT_TRUE(promoted->begin_run(run, 1'700'000'000'000));
    const auto descriptor = PipelinedExchangeCore::read_descriptor(run, 0);
    ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(descriptor->sequence, -1);
    auto restored = make_standby_core(Shape{1, 1});
    EXPECT_EQ(StandbyReplica::restore(*restored, run, 0), std::optional<std::int64_t>{-1});
}

TEST(Fencing, APrimaryThatHearsOfANewerEpochAnswersNothingMore) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    ASSERT_TRUE(journal.start_journal(0));
    auto primary = make_promotable(Shape{1, 1}, 3, Replicator::Config::OnLoss::DEGRADE);
    primary->set_storage(journal);
    primary->set_replication(endpoint);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->replicator()->degraded());

    const auto hello = [&endpoint](std::uint64_t epoch, bool same_rules) {
        std::unique_ptr<ReplicationLink> link = endpoint.connect();
        std::vector<std::byte> bytes = hello_bytes(-1, epoch);
        if (!same_rules) {
            bytes.back() ^= std::byte{1};
        }
        EXPECT_TRUE(link->send(bytes));
        return link;
    };
    auto older = hello(2, true);
    wait_until([&] { return primary->replicator()->counters().refused > 0; });
    EXPECT_EQ(primary->replicator()->counters().refused, 1U);
    EXPECT_FALSE(primary->failed());
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(71, 500, 1'000))));

    auto stranger = hello(4, false);
    wait_until([&] { return primary->replicator()->counters().refused > 1; });
    EXPECT_EQ(primary->replicator()->counters().refused, 2U);
    EXPECT_FALSE(primary->failed()) << "a stranger fenced the primary";

    auto newer = hello(4, true);
    wait_until([&] { return primary->failed(); });
    ASSERT_TRUE(primary->failed());
    EXPECT_NE(primary->failure().what.find("epoch"), std::string::npos) << primary->failure().what;
    OrderCommand cmd = trading_stream(72, 1, 5'000).front();
    ASSERT_EQ(cmd.command, OrderCommandType::PLACE_ORDER);
    EXPECT_EQ(primary->submit_client(cmd), PipelinedExchangeCore::kRefused)
        << "a fenced primary took a command";
    primary->stop();
}

TEST(ReplicatorProgress,
     PastItsProofOfProgressItLetsTheStandbyGoAndTurnsAwayItsEpochButHearsANewerOne) {
    constexpr std::int64_t kProved = std::numeric_limits<std::int64_t>::max();
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    ASSERT_TRUE(journal.start_journal(0));
    auto primary = make_promotable(Shape{1, 1}, 3, Replicator::Config::OnLoss::WAIT);
    primary->set_storage(journal);
    primary->set_replication(endpoint);
    std::atomic<std::int64_t> proved{kProved};
    primary->set_progress(proved);
    auto standby_core = make_standby_core(Shape{1, 1});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.epoch = 3}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const Replicator& replicator = *primary->replicator();
    ASSERT_TRUE(replicator.connected());
    EXPECT_FALSE(replicator.quiet()) << "quiet while its progress is proved";
    EXPECT_EQ(replicator.counters().quiets, 0U);
    EXPECT_TRUE(replicator.looping());
    const std::uint64_t rounds = replicator.rounds();
    wait_until([&] { return replicator.rounds() > rounds + 1'000; });
    EXPECT_GT(replicator.rounds(), rounds + 1'000) << "the loop counts its idle rounds too";
    const std::uint64_t refused_before = replicator.counters().refused;

    proved.store(0);
    wait_until([&] { return replicator.quiet() && standby.disconnected(); });
    ASSERT_TRUE(replicator.quiet());
    EXPECT_TRUE(standby.disconnected()) << "the standby still hears a primary that is quiet";
    EXPECT_FALSE(replicator.connected());
    EXPECT_EQ(replicator.counters().quiets, 1U);
    {
        const Exposition exposition{primary_metrics(*primary)};
        EXPECT_TRUE(exposition.well_formed);
        EXPECT_EQ(exposition.at("oeme_replication_quiet"), 1.0);
        EXPECT_EQ(exposition.at("oeme_replication_quiets_total"), 1.0);
    }
    standby.stop();
    const std::uint64_t heard = standby.heard();

    FakeStandby same{endpoint.connect()};
    same.send(ReplicationMessage::HELLO, -1, test_hello(), 3);
    EXPECT_FALSE(same.next(2s).has_value()) << "a quiet primary answered a standby of its epoch";
    standby.start(endpoint.connect());
    wait_until([&] { return standby.disconnected(); });
    EXPECT_TRUE(standby.disconnected());
    EXPECT_EQ(standby.heard(), heard) << "the standby heard a quiet primary";
    standby.stop();
    EXPECT_FALSE(replicator.connected());
    EXPECT_EQ(replicator.counters().refused, refused_before)
        << "a standby turned away for want of progress was counted as refused";
    EXPECT_EQ(replicator.counters().quiets, 1U) << "one quiet spell counted once";
    EXPECT_FALSE(primary->failed());

    proved.store(kProved);
    wait_until([&] { return !replicator.quiet(); });
    EXPECT_FALSE(replicator.quiet());
    standby.start(endpoint.connect());
    wait_until([&] { return replicator.connected(); });
    ASSERT_TRUE(replicator.connected());
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(73, 200, 1'000))));
    EXPECT_GT(standby.heard(), heard);
    EXPECT_EQ(replicator.counters().quiets, 1U);

    proved.store(0);
    wait_until([&] { return replicator.quiet() && standby.disconnected(); });
    ASSERT_TRUE(replicator.quiet());
    EXPECT_EQ(replicator.counters().quiets, 2U);
    standby.stop();
    FakeStandby newer{endpoint.connect()};
    newer.send(ReplicationMessage::HELLO, -1, test_hello(), 4);
    wait_until([&] { return primary->failed(); });
    ASSERT_TRUE(primary->failed()) << "a quiet primary did not hear of a newer epoch";
    EXPECT_NE(primary->failure().what.find("fenced"), std::string::npos) << primary->failure().what;
    primary->stop();
}

TEST(StandbyLost, AStandbyBackWithLessThanWasAcknowledgedIsNotWaitedForUntilItHasIt) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 200ms);
    std::atomic<std::int64_t> lease{std::numeric_limits<std::int64_t>::max()};
    primary->set_lease(lease);
    auto standby_core = make_standby_core(Shape{});
    auto gate = std::make_unique<GateLink>(endpoint.connect());
    GateLink* gate_view = gate.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(gate));
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_FALSE(primary->replicator()->degraded());

    lease.store(0);
    gate_view->shut();
    static_cast<void>(send_all(*primary, feed, trading_stream(24, 20, 1'000)));
    wait_until([&] { return primary->replicator()->degraded(); });
    ASSERT_TRUE(primary->replicator()->degraded());
    standby.stop();

    FakeStandby empty{endpoint.connect()};
    empty.send(ReplicationMessage::HELLO, -1, test_hello());
    ASSERT_TRUE(empty.next().has_value()) << "the standby was not taken";
    std::this_thread::sleep_for(50ms);
    EXPECT_TRUE(primary->replicator()->degraded())
        << "waited for again before it held what was answered";
    empty.close();
    lease.store(std::numeric_limits<std::int64_t>::max());
    primary->stop();
}

class SlowAckLink final : public ReplicationLink {
public:
    SlowAckLink(std::unique_ptr<ReplicationLink> inner, std::chrono::microseconds delay)
        : inner_{std::move(inner)}, delay_{delay} {}
    bool send(std::span<const std::byte> bytes) override {
        std::this_thread::sleep_for(delay_);
        return inner_->send(bytes);
    }
    std::ptrdiff_t receive(std::span<std::byte> into) override { return inner_->receive(into); }
    void close() noexcept override { inner_->close(); }

private:
    std::unique_ptr<ReplicationLink> inner_;
    std::chrono::microseconds delay_;
};

TEST(StandbyLost, AStandbyBackUnderSteadyTrafficIsWaitedForAgain) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 200ms);
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    standby.stop();
    wait_until([&] { return primary->replicator()->degraded(); });
    ASSERT_TRUE(primary->replicator()->degraded());

    std::atomic<bool> sending{true};
    std::int64_t last = -1;
    std::thread traffic{[&] {
        for (std::int64_t i = 0; sending.load(); ++i) {
            last =
                send_all(*primary, feed,
                         trading_stream(300 + static_cast<std::uint64_t>(i), 20, 1'000 + 100 * i));
            std::this_thread::sleep_for(200us);
        }
    }};
    standby.start(std::make_unique<SlowAckLink>(endpoint.connect(), 2ms));
    wait_until([&] { return !primary->replicator()->degraded(); }, 5s);
    const bool whole = !primary->replicator()->degraded();
    sending.store(false);
    traffic.join();
    EXPECT_TRUE(whole) << "a standby back under steady traffic was never waited for again";
    EXPECT_TRUE(primary->await(last));
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    EXPECT_FALSE(standby.failed()) << standby.failure();
}

TEST(CatchUp, AStandbyWhoseGapHoldsNoJournaledRecordIsBroughtUpAtOnce) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{});
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last_record = send_all(*primary, feed, setup_stream());
    ASSERT_TRUE(primary->await(last_record));
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value() && *agreed);
    standby.stop();
    wait_until([&] { return !primary->replicator()->connected(); });

    FakeStandby back{endpoint.connect()};
    back.send(ReplicationMessage::HELLO, last_record, test_hello());
    wait_until([&] { return primary->replicator()->connected(); }, 2s);
    EXPECT_TRUE(primary->replicator()->connected()) << "still catching up, with nothing to send";
    back.close();
    primary->stop();
}

TEST(Probe, AProbeThatTimedOutIsNotDeliveredLater) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kDegrade, 100ms);
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    standby.stop();
    wait_until([&] { return primary->replicator()->degraded(); });
    ASSERT_TRUE(primary->replicator()->degraded());

    EXPECT_FALSE(primary->probe_replica(20ms).has_value()) << "answered with no standby";
    standby.start(endpoint.connect());
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(25, 200, 1'000))));
    std::this_thread::sleep_for(100ms);
    primary->stop();
    standby.stop();
    EXPECT_EQ(standby.counters().probes_matched + standby.counters().probes_mismatched, 0U)
        << "the probe that timed out was delivered on the next link";
}

TEST(Witness, APrimaryAloneAnswersOnlyWhileItHoldsTheLease) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    ASSERT_TRUE(journal.start_journal(0));
    auto primary = make_promotable(Shape{1, 1}, 1, Replicator::Config::OnLoss::DEGRADE);
    std::atomic<std::int64_t> lease{std::numeric_limits<std::int64_t>::max()};
    primary->set_storage(journal);
    primary->set_replication(endpoint);
    primary->set_lease(lease);
    std::atomic<int> answered{0};
    primary->set_results_handler(
        [&](const OrderCommand&, const EventPoolView&) { answered.fetch_add(1); });
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->replicator()->degraded());

    lease.store(0);
    const int before = answered.load();
    const std::vector<OrderCommand> orders = trading_stream(91, 20, 1'000);
    for (const OrderCommand& cmd : orders) {
        if (cmd.command != OrderCommandType::TIME_TICK) {
            ASSERT_NE(primary->submit_client(cmd), PipelinedExchangeCore::kRefused);
        }
    }
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(answered.load(), before) << "answered alone with the lease run out";

    lease.store(std::numeric_limits<std::int64_t>::max());
    wait_until([&] { return answered.load() > before; });
    EXPECT_GT(answered.load(), before);

    std::thread{[&] {
        primary->fence("replication: the witness gave the role away; fenced");
    }}.join();
    wait_until([&] { return primary->failed(); });
    EXPECT_TRUE(primary->failed());
    EXPECT_NE(primary->failure().what.find("witness"), std::string::npos)
        << primary->failure().what;
    primary->stop();
}

TEST(Heartbeat, AnIdlePrimaryIsHeardAndASilentOneIsTakenForGone) {
    // Both on one clock, which runs 5 ms a real millisecond.
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary =
        make_primary(journal, endpoint, Shape{1, 1}, PipelineConfig{}.replica_retained_bytes, 1'024,
                     Replicator::Config::OnLoss::WAIT, 1s, &clock);
    auto standby_core = make_standby_core(Shape{1, 1});
    StandbyReplica standby{*standby_core, nullptr,
                           StandbyReplica::Config{.silence = 100ms, .clock = &clock}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    // The clock moves only while the primary is heard, so starved threads cannot make it silent.
    std::uint64_t heard = standby.heard();
    auto heard_at = clock.now();
    for (int step = 0; step < 120 && !standby.disconnected(); ++step) {
        if (clock.now() - heard_at >= 50ms) {
            wait_until([&] { return standby.heard() != heard || standby.disconnected(); });
        }
        if (const std::uint64_t now_heard = standby.heard(); now_heard != heard) {
            heard = now_heard;
            heard_at = clock.now();
        }
        if (clock.now() - heard_at >= 50ms) {
            ADD_FAILURE() << "an idle primary sent nothing for 10 s";
            break;
        }
        clock.advance(5ms);
        std::this_thread::sleep_for(1ms);
    }
    ASSERT_FALSE(standby.disconnected()) << "an idle primary was taken for gone";
    primary->stop();
    standby.stop();

    MemoryEndpoint quiet;
    auto other_core = make_standby_core(Shape{1, 1});
    StandbyReplica other{
        *other_core, nullptr,
        StandbyReplica::Config{.silence = std::chrono::minutes{10}, .clock = &clock}};
    other.start(quiet.connect());
    std::unique_ptr<ReplicationLink> silent = quiet.accept(1s);
    ASSERT_NE(silent, nullptr);
    clock.advance(std::chrono::minutes{9});
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(other.disconnected()) << "taken for gone before its silence";
    run_clock_until(clock, [&] { return other.disconnected(); }, std::chrono::seconds{10});
    EXPECT_TRUE(other.disconnected());
    other.stop();
}

TEST(Heartbeat, AStandbyThatGivesASilentPrimaryUpClosesTheLinkAndTheStopUnderWaitReturns) {
    ManualClock primary_clock;
    ManualClock standby_clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary =
        make_primary(journal, endpoint, Shape{1, 1}, PipelineConfig{}.replica_retained_bytes, 1'024,
                     Replicator::Config::OnLoss::WAIT, 1s, &primary_clock);
    auto standby_core = make_standby_core(Shape{1, 1});
    StandbyReplica standby{*standby_core, nullptr,
                           StandbyReplica::Config{.silence = 100ms, .clock = &standby_clock}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const Replicator& replicator = *primary->replicator();
    wait_until([&] { return replicator.connected(); });
    ASSERT_TRUE(replicator.connected());
    run_clock_until(standby_clock, [&] { return standby.disconnected(); });
    ASSERT_TRUE(standby.disconnected()) << "the standby never gave the silent primary up";
    ASSERT_FALSE(standby.failed()) << standby.failure();

    wait_until([&] { return !replicator.connected(); }, 5s);
    EXPECT_FALSE(replicator.connected()) << "the primary holds a link its standby gave up";

    // On its own thread so that a regression fails here rather than hangs.
    std::atomic<bool> stopped{false};
    std::thread stopper{[&] {
        primary->stop();
        stopped.store(true);
    }};
    wait_until([&] { return stopped.load(); }, 10s);
    EXPECT_TRUE(stopped.load()) << "the stop waited on a standby that had given the primary up";
    standby.stop();
    stopper.join();
    EXPECT_TRUE(primary->failed()) << "a primary that waits for its standby stopped without one";
}

TEST(StandbyLost,
     AStoppingPrimaryThatWaitsGivesUpAStandbyThatAcknowledgesNothingForTheLossTimeout) {
    ManualClock frozen;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary =
        make_primary(journal, endpoint, Shape{1, 1}, PipelineConfig{}.replica_retained_bytes, 1'024,
                     Replicator::Config::OnLoss::WAIT, 200ms, &frozen);
    auto standby_core = make_standby_core(Shape{1, 1});
    auto gate = std::make_unique<GateLink>(endpoint.connect());
    GateLink* gate_view = gate.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(gate));
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    wait_until([&] { return primary->replicator()->connected(); });
    ASSERT_TRUE(primary->replicator()->connected());

    gate_view->shut();
    const auto began = std::chrono::steady_clock::now();
    std::atomic<bool> stopped{false};
    std::thread stopper{[&] {
        primary->stop();
        stopped.store(true);
    }};
    wait_until([&] { return stopped.load(); }, 10s);
    const auto took = std::chrono::steady_clock::now() - began;
    EXPECT_TRUE(stopped.load()) << "the stop waited on a standby that acknowledged nothing";
    standby.stop();
    stopper.join();
    EXPECT_GE(took, 200ms) << "the standby was not given the loss timeout";
    EXPECT_TRUE(primary->failed());
    EXPECT_NE(primary->failure().what.find("acknowledged nothing"), std::string::npos)
        << primary->failure().what;
}

TEST(RetainedCopy, AFullCopyIsHeldByTheStandbyUntilItAcknowledges) {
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
    const Replicator& replicator = *primary->replicator();
    EXPECT_FALSE(replicator.held_by_standby()) << "held while the standby acknowledges";
    EXPECT_FALSE(primary->stage_positions().held_by_standby);

    gate_view->shut();
    const std::int64_t last = send_all(*primary, feed, trading_stream(10, 30'000, 1'000));
    wait_until([&] { return replicator.held_by_standby() || primary->failed(); });
    ASSERT_TRUE(replicator.held_by_standby()) << "the retained copy was never full";
    EXPECT_GT(replicator.counters().stalls, 0U);
    PipelinedExchangeCore::StagePositions held = primary->stage_positions();
    wait_until([&] {
        std::this_thread::sleep_for(50ms);
        const PipelinedExchangeCore::StagePositions now = primary->stage_positions();
        const bool still = now.journal == held.journal && now.grouping == held.grouping
                           && now.durable == held.durable;
        held = now;
        return still;
    });
    ASSERT_TRUE(held.held_by_standby);
    EXPECT_LT(held.results, last);
    for (const StageMark& stage : primary_stages(held)) {
        if (stage.name == "grouping" || stage.name == "journal" || stage.name == "durable"
            || stage.name == "replicated") {
            EXPECT_TRUE(stage.waits_on_peer) << stage.name << " not taken for the standby's wait";
        }
    }
    StallWatch watch;
    const StallWatch::Clock::time_point t0 = StallWatch::Clock::now();
    EXPECT_EQ(watch.observe(primary_stages(held), t0, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(primary->stage_positions()), t0 + 1min, 1s), "")
        << "the standby's wait was held against the primary";

    gate_view->open();
    ASSERT_TRUE(primary->await(last)) << primary->failure().what;
    EXPECT_FALSE(replicator.held_by_standby()) << "still held once the standby acknowledged";
    EXPECT_FALSE(primary->stage_positions().held_by_standby);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(StandbyLost, AStandbyBackWithLessThanWasAnsweredIsNotWholeUntilItHasIt) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{},
                                PipelineConfig{}.replica_retained_bytes, 1'024, kWait);
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(41, 300, 1'000))));
    const std::int64_t answered = send_all(*primary, feed, trading_stream(42, 300, 10'000));
    ASSERT_TRUE(primary->await(answered));
    const Replicator& replicator = *primary->replicator();
    EXPECT_TRUE(replicator.standby_whole());
    EXPECT_GE(replicator.acknowledged(), answered);

    standby.stop();
    wait_until([&] { return !replicator.connected(); });
    ASSERT_FALSE(replicator.connected());
    EXPECT_FALSE(replicator.degraded());
    EXPECT_TRUE(replicator.standby_whole()) << "a standby gone with everything answered";

    const std::uint64_t connections = replicator.counters().connections;
    FakeStandby back{endpoint.connect()};
    back.send(ReplicationMessage::HELLO, -1, test_hello());
    wait_until([&] {
        return replicator.counters().connections > connections && replicator.acknowledged() == -1;
    });
    ASSERT_GT(replicator.counters().connections, connections) << "the standby was not taken";
    EXPECT_EQ(replicator.acknowledged(), -1) << "what it said it holds";
    EXPECT_FALSE(replicator.degraded());
    EXPECT_FALSE(replicator.standby_whole()) << "whole while it lacks what was answered";

    std::optional<ReplicationHeader> frame;
    do {
        frame = back.next();
    } while (frame.has_value() && frame->type != ReplicationMessage::FRAME);
    ASSERT_TRUE(frame.has_value()) << "no frame came";
    ASSERT_LT(frame->sequence, answered);
    back.send(ReplicationMessage::ACK, frame->sequence, {});
    wait_until([&] { return replicator.acknowledged() == frame->sequence; });
    EXPECT_EQ(replicator.acknowledged(), frame->sequence);
    EXPECT_FALSE(replicator.standby_whole()) << "whole with part of what was answered";

    while (frame.has_value()
           && (frame->type != ReplicationMessage::FRAME || frame->sequence < answered)) {
        frame = back.next();
    }
    ASSERT_TRUE(frame.has_value()) << "the frames to what was answered did not come";
    back.send(ReplicationMessage::ACK, frame->sequence, {});
    wait_until([&] { return replicator.standby_whole(); });
    EXPECT_TRUE(replicator.standby_whole()) << "not whole once it held everything answered";
    EXPECT_GE(replicator.acknowledged(), answered);
    back.close();
    wait_until([&] { return !replicator.connected(); });

    const std::int64_t holds = replicator.acknowledged();
    const std::uint64_t again = replicator.counters().connections;
    FakeStandby whole{endpoint.connect()};
    whole.send(ReplicationMessage::HELLO, holds, test_hello());
    wait_until([&] {
        return replicator.counters().connections > again && replicator.acknowledged() == holds;
    });
    ASSERT_GT(replicator.counters().connections, again);
    EXPECT_EQ(replicator.acknowledged(), holds);
    EXPECT_TRUE(replicator.standby_whole());
    whole.close();
    primary->stop();
}

class HeldEndpoint final : public ReplicationEndpoint {
public:
    ~HeldEndpoint() override { release(); }
    std::unique_ptr<ReplicationLink> accept(std::chrono::milliseconds wait) override {
        std::unique_lock lock{mutex_};
        entered_ = true;
        changed_.notify_all();
        changed_.wait(lock, [this] { return released_; });
        lock.unlock();
        std::this_thread::sleep_for(wait);
        return nullptr;
    }
    [[nodiscard]] bool await_entered(std::chrono::milliseconds wait) {
        std::unique_lock lock{mutex_};
        return changed_.wait_for(lock, wait, [this] { return entered_; });
    }
    void release() {
        const std::lock_guard lock{mutex_};
        released_ = true;
        changed_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false;
    bool released_ = false;
};

TEST(Fencing, AFenceHaltsTheCoreAtOnceEvenWhileItsReplicatorIsHeldUp) {
    HeldEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kWait);
    // Released even when an assertion fails: the core's stop joins the held loop.
    const struct ReleaseAtExit {
        HeldEndpoint* endpoint;
        ~ReleaseAtExit() { endpoint->release(); }
    } release_at_exit{&endpoint};
    primary->start();
    ASSERT_TRUE(endpoint.await_entered(10s)) << "the replicator never looked for a standby";
    OrderCommand cmd = trading_stream(73, 1, 5'000).front();
    ASSERT_EQ(cmd.command, OrderCommandType::PLACE_ORDER);
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(primary->failed()) << "a replicator held up failed the core";
    EXPECT_GE(primary->submit_client(cmd), 0) << "an order refused before any fence";

    constexpr const char* kWhy = "replication: the witness gave the role to a newer epoch; fenced";
    std::thread{[&] { primary->fence(kWhy); }}.join();
    EXPECT_TRUE(primary->failed()) << "fenced, and not failed until the replicator's loop turned";
    EXPECT_EQ(primary->failure().what, kWhy);
    ++cmd.order_id;
    EXPECT_EQ(primary->submit_client(cmd), PipelinedExchangeCore::kRefused)
        << "a fenced primary took an order while its replicator was held up";
    EXPECT_FALSE(primary->replicator()->failed()) << "the loop turned while held";

    endpoint.release();
    wait_until([&] { return primary->replicator()->failed(); });
    EXPECT_TRUE(primary->replicator()->failed()) << "the replicator never heard of the fence";
    EXPECT_EQ(primary->replicator()->failure(), kWhy);
    EXPECT_EQ(primary->failure().what, kWhy) << "the fence's reason comes first";
    primary->stop();
}

TEST(Handover, ALostHandoverIsSentAgainToTheStandbyBackAndTakenOnlyOnceNoneComesBack) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last = send_all(*primary, feed, setup_stream());
    ASSERT_TRUE(primary->await(last));
    const Replicator& replicator = *primary->replicator();

    ASSERT_TRUE(primary->handover(last));
    std::this_thread::sleep_for(Replicator::kHandoverGrace * 2);
    EXPECT_FALSE(replicator.handover_taken()) << "taken with no standby to take it";
    EXPECT_FALSE(primary->failed()) << primary->failure().what;

    {
        FakeStandby first{endpoint.connect()};
        first.send(ReplicationMessage::HELLO, -1, test_hello());
        std::int64_t framed = -1;
        std::optional<ReplicationHeader> got = first.next();
        while (got.has_value() && got->type != ReplicationMessage::HANDOVER) {
            if (got->type == ReplicationMessage::FRAME) {
                framed = std::max(framed, got->sequence);
            }
            got = first.next();
        }
        ASSERT_TRUE(got.has_value()) << "no HANDOVER to a standby that came after it was asked";
        EXPECT_EQ(got->sequence, last);
        EXPECT_GE(framed, last) << "a HANDOVER before the last command's frame";
        first.close();
    }
    FakeStandby back{endpoint.connect()};
    back.send(ReplicationMessage::HELLO, last, test_hello());
    std::optional<ReplicationHeader> again = back.next();
    while (again.has_value() && again->type != ReplicationMessage::HANDOVER) {
        again = back.next();
    }
    ASSERT_TRUE(again.has_value()) << "a standby back within the wait was not told again";
    EXPECT_EQ(again->sequence, last);
    EXPECT_FALSE(replicator.handover_taken())
        << "taken while a standby that greeted again is there";

    const auto closed = std::chrono::steady_clock::now();
    back.close();
    wait_until([&] { return replicator.handover_taken(); });
    EXPECT_TRUE(replicator.handover_taken());
    EXPECT_GE(std::chrono::steady_clock::now() - closed, Replicator::kHandoverGrace)
        << "taken as its link went, before a standby back had the grace to greet";
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST(Handover, AskedBeforeTheLastCommandsFramesItGoesOnlyAfterThem) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 50ms);
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t first = send_all(*primary, feed, setup_stream());
    ASSERT_TRUE(primary->await(first));
    const Replicator& replicator = *primary->replicator();

    FakeStandby standby{endpoint.connect()};
    standby.send(ReplicationMessage::HELLO, first, test_hello());
    wait_until([&] { return replicator.connected(); });
    ASSERT_TRUE(replicator.connected());

    std::vector<OrderCommand> more;
    for (std::int64_t i = 0; i < 64; ++i) {
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = kFirstUid;
        deposit.symbol = kUsd;
        deposit.price = 1;
        deposit.order_id = 1'000'000 + i;
        deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        more.push_back(deposit);
    }
    const std::int64_t last = first + static_cast<std::int64_t>(more.size());
    ASSERT_TRUE(primary->handover(last));
    std::this_thread::sleep_for(Replicator::kHandoverGrace);
    ASSERT_EQ(send_all(*primary, feed, more), last)
        << "the deposits did not take one sequence each";

    std::int64_t framed = first;
    std::optional<ReplicationHeader> got = standby.next();
    while (got.has_value() && got->type != ReplicationMessage::HANDOVER) {
        if (got->type == ReplicationMessage::FRAME) {
            framed = std::max(framed, got->sequence);
        }
        got = standby.next();
    }
    ASSERT_TRUE(got.has_value()) << "no HANDOVER after the last command's frame";
    EXPECT_EQ(got->sequence, last);
    EXPECT_GE(framed, last) << "a HANDOVER before the last command's frame";
    primary->stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

} // namespace
} // namespace oeme::core
