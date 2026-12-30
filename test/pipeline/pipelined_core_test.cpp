// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "support/stream_feed.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <limits>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <random>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include "pipeline/pipelined_core_support.hpp"

namespace oeme::core {
namespace {
using namespace pipelined_testing;

TEST(PipelinedCore, MatchingAndDeliveryReleaseALongBatchAsTheyGoAndTheJournalDoesNot) {
    // Results wait for the journal's block: released sooner, an answer could precede the disk.
    EXPECT_TRUE(BatchProcessor<stages::Match>::kReleasesWithinBatch);
    EXPECT_TRUE(BatchProcessor<stages::Deliver>::kReleasesWithinBatch);
    EXPECT_FALSE(BatchProcessor<stages::Journal>::kReleasesWithinBatch);
}

TEST(PipelinedCore, TheResultsStageAnswersNothingPastWhatTheJournalWrote) {
    std::atomic<std::int64_t> written{4};
    int calls = 0;
    ExchangeCore::ResultsHandler handler = [&calls](const OrderCommand&, const EventPoolView&) {
        ++calls;
    };
    std::vector<MatcherEventPool*> pools;
    stages::Answers answers;
    std::int64_t group = 0;
    std::vector<std::uint8_t> routes(8, 0);
    std::vector<std::int64_t> shard_counts(1, 0);
    const stages::Deliver deliver{.handler = &handler,
                                  .pools = &pools,
                                  .answers = &answers,
                                  .group = &group,
                                  .routes = routes.data(),
                                  .route_mask = routes.size() - 1,
                                  .shard_counts = &shard_counts,
                                  .written_to = &written};
    CoreCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.result_code = CommandResultCode::SUCCESS;

    answers.query_sequence = 4;
    deliver(4, cmd, false);
    EXPECT_EQ(calls, 1) << "a command whose block was written was not answered";
    EXPECT_EQ(answers.query_code, CommandResultCode::SUCCESS) << "nor taken for the query's answer";
    EXPECT_EQ(shard_counts[0], 1);

    answers.query_sequence = 5;
    answers.query_code = CommandResultCode::NEW;
    deliver(5, cmd, false);
    EXPECT_EQ(calls, 1) << "a command whose block was not written was answered";
    EXPECT_EQ(answers.query_code, CommandResultCode::NEW) << "nor taken for the query's answer";
}

TEST(PipelinedCore, TheResultsStageAnswersNothingOnceAStageHasFailed) {
    std::atomic<std::int64_t> first_failed{std::numeric_limits<std::int64_t>::max()};
    int calls = 0;
    ExchangeCore::ResultsHandler handler = [&calls](const OrderCommand&, const EventPoolView&) {
        ++calls;
    };
    std::vector<MatcherEventPool*> pools;
    stages::Answers answers;
    std::int64_t group = 0;
    std::vector<std::uint8_t> routes(8, 0);
    std::vector<std::int64_t> shard_counts(1, 0);
    const stages::Deliver deliver{.handler = &handler,
                                  .pools = &pools,
                                  .answers = &answers,
                                  .group = &group,
                                  .routes = routes.data(),
                                  .route_mask = routes.size() - 1,
                                  .shard_counts = &shard_counts,
                                  .first_failed = &first_failed};
    CoreCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    deliver(1, cmd, false);
    EXPECT_EQ(calls, 1);
    first_failed.store(3);
    deliver(2, cmd, false);
    EXPECT_EQ(calls, 2) << "a command before the failure, which every stage ran, was not answered";
    deliver(3, cmd, false);
    deliver(4, cmd, false);
    EXPECT_EQ(calls, 2) << "a command was answered from the failing one on";
}

std::optional<std::int64_t> journal_base_after(CommandResultCode outcome, CommandResultCode later) {
    RingBuffer<CoreCommand> ring{8};
    MemorySnapshotStorage store;
    EXPECT_TRUE(store.start_journal(0));
    SnapshotStorage* storage = &store;
    JournalWriter writer;
    Sequence risk_at;
    Sequence matching_at;
    risk_at.set(16);
    matching_at.set(16);
    std::vector<const Sequence*> risk_done{&risk_at};
    std::vector<const Sequence*> matching_done{&matching_at};
    std::int64_t half = -1;
    std::int64_t half_id = 0;
    bool half_ok = false;
    std::int64_t group = 0;
    const stages::Journal journal{.writer = &writer,
                                  .storage = &storage,
                                  .ring = &ring,
                                  .risk_done = &risk_done,
                                  .matching_done = &matching_done,
                                  .matching_half = &half,
                                  .matching_half_id = &half_id,
                                  .matching_half_ok = &half_ok,
                                  .group = &group};
    CoreCommand& matching = ring[1];
    matching.command = OrderCommandType::PERSIST_STATE_MATCHING;
    matching.order_id = 77;
    matching.result_code = outcome;
    journal(1, matching, true);
    matching = CoreCommand{};
    matching.command = OrderCommandType::PLACE_ORDER;
    matching.result_code = later;
    CoreCommand& risk = ring[2];
    risk.command = OrderCommandType::PERSIST_STATE_RISK;
    risk.order_id = 77;
    risk.result_code = CommandResultCode::SUCCESS;
    journal(2, risk, true);
    return store.journal_base_now();
}

TEST(PipelinedCore, TheJournalTakesAPersistsMatchingOutcomeWhileItHoldsTheSlot) {
    // Past the matching half, its slot may already hold a later command when the risk half comes.
    EXPECT_EQ(journal_base_after(CommandResultCode::SUCCESS, CommandResultCode::NEW),
              std::optional<std::int64_t>{77})
        << "the journal stayed on the old base after both halves were written";
}

TEST(PipelinedCore, TheJournalStaysOnItsBaseWhenThePersistsMatchingHalfFailed) {
    EXPECT_NE(journal_base_after(CommandResultCode::STATE_PERSIST_MATCHING_ENGINE_FAILED,
                                 CommandResultCode::SUCCESS),
              std::optional<std::int64_t>{77})
        << "the journal moved to a base whose matching half was not written";
}

TEST(PipelinedCore, TheGroupingStageNotesTheShardThatOwnsTheSymbol) {
    using T = OrderCommandType;
    std::vector<std::uint8_t> routes(8, 0);
    const stages::Route route{.routes = routes.data(), .mask = 7, .shard_mask = 3};

    CoreCommand cmd{};
    cmd.command = T::PLACE_ORDER;
    for (std::int32_t symbol = -9; symbol <= 9; ++symbol) {
        cmd.symbol = symbol;
        route(13, cmd);
        for (std::int32_t id = 0; id < 4; ++id) {
            EXPECT_EQ(routes[5] == id, ShardSpec::of(id, 4).owns(symbol)) << symbol << " " << id;
        }
    }

    cmd.symbol = 6;
    for (const T type : {T::CANCEL_ORDER, T::MOVE_ORDER, T::REDUCE_ORDER, T::CANCEL_ALL_ORDERS,
                         T::LIQUIDATE, T::TIME_TICK, T::ORDER_BOOK_REQUEST}) {
        cmd.command = type;
        route(2, cmd);
        EXPECT_EQ(routes[2], 2) << static_cast<int>(to_code(type));
    }
    for (const T type : {T::NOP, T::RESET, T::BINARY_DATA_COMMAND, T::BINARY_DATA_QUERY,
                         T::PERSIST_STATE_MATCHING, T::ADD_USER, T::SHUTDOWN_SIGNAL}) {
        cmd.command = type;
        route(2, cmd);
        EXPECT_EQ(routes[2], stages::Route::kEveryShard) << static_cast<int>(to_code(type));
    }

    // With 256 shards the last one's number is the every-shard marker; 128 still fit.
    const stages::Route wide{.routes = routes.data(), .mask = 7, .shard_mask = 255};
    cmd.command = T::PLACE_ORDER;
    cmd.symbol = 6;
    wide(3, cmd);
    EXPECT_EQ(routes[3], stages::Route::kEveryShard);
    const stages::Route widest_named{.routes = routes.data(), .mask = 7, .shard_mask = 127};
    widest_named(3, cmd);
    EXPECT_EQ(routes[3], 6);
}

TEST(PipelinedCore, TheGroupingStageNotesWhichRiskShardHasAnythingToDo) {
    using T = OrderCommandType;
    std::vector<std::uint8_t> routes(8, 0);
    std::vector<std::uint8_t> notes(8, 0);
    const stages::Route route{.routes = routes.data(),
                              .mask = 7,
                              .shard_mask = 3,
                              .risk_notes = notes.data(),
                              .risk_mask = 1};
    CoreCommand cmd{};
    for (const T type : {T::PLACE_ORDER, T::CANCEL_ALL_ORDERS, T::CANCEL_ACCOUNT_ORDERS}) {
        cmd.command = type;
        for (std::int64_t uid = -3; uid <= 6; ++uid) {
            cmd.uid = uid;
            route(5, cmd);
            for (std::int32_t id = 0; id < 2; ++id) {
                EXPECT_EQ(notes[5] == id, ShardSpec::of(id, 2).owns(uid))
                    << static_cast<int>(to_code(type)) << " " << uid << " " << id;
            }
        }
    }
    for (const T type :
         {T::CANCEL_ORDER, T::MOVE_ORDER, T::REDUCE_ORDER, T::TIME_TICK, T::ORDER_BOOK_REQUEST}) {
        cmd.command = type;
        route(2, cmd);
        EXPECT_EQ(notes[2], stages::Route::kNoRisk) << static_cast<int>(to_code(type));
    }
    for (const T type :
         {T::ADD_USER, T::BALANCE_ADJUSTMENT, T::SUSPEND_USER, T::LIQUIDATE, T::SET_MARK_PRICE,
          T::BINARY_DATA_QUERY, T::PERSIST_STATE_RISK, T::RESET, T::SHUTDOWN_SIGNAL, T::NOP}) {
        cmd.command = type;
        route(2, cmd);
        EXPECT_EQ(notes[2], stages::Route::kEveryRisk) << static_cast<int>(to_code(type));
    }

    CommandArena arena{1}; // a group's start is a flag with its number beside it
    arena[0].command = T::CANCEL_ORDER;
    arena[0].start_group(3);
    route(4, arena[0]);
    EXPECT_EQ(notes[4], stages::Route::kNoRisk | stages::Route::kGroupStarts);

    const stages::RiskHold hold{.risk = nullptr, .notes = notes.data(), .note_mask = 7, .shard = 1};
    EXPECT_TRUE(hold.picks());
    EXPECT_TRUE(hold.passes(stages::Route::kNoRisk));
    EXPECT_TRUE(hold.passes(0));
    EXPECT_FALSE(hold.passes(1));
    EXPECT_FALSE(hold.passes(1 | stages::Route::kGroupStarts));
    EXPECT_FALSE(hold.passes(stages::Route::kEveryRisk));
}

TEST(PipelinedCore, AnR1ShardSelectsItsOwnCommandsAndTheGroupStarts) {
    std::mt19937_64 rng{162};
    std::vector<std::uint8_t> notes(256);
    for (int round = 0; round < 2000; ++round) {
        for (auto& note : notes) {
            const auto who = rng() % 6;
            note = static_cast<std::uint8_t>(who == 4   ? stages::Route::kEveryRisk
                                             : who == 5 ? stages::Route::kNoRisk
                                                        : who);
            if (rng() % 9 == 0) {
                note = static_cast<std::uint8_t>(note | stages::Route::kGroupStarts);
            }
        }
        const auto shard = static_cast<std::uint8_t>(rng() % 4);
        const stages::RiskHold hold{
            .risk = nullptr, .notes = notes.data(), .note_mask = 255, .shard = shard};
        const auto from = static_cast<std::int64_t>(rng() % 1000);
        const std::int64_t to = from + static_cast<std::int64_t>(rng() % 64);
        std::vector<std::int64_t> expected;
        for (std::int64_t sequence = from; sequence <= to; ++sequence) {
            const std::uint8_t note = notes[static_cast<std::size_t>(sequence) & 255];
            if ((note & stages::Route::kGroupStarts) != 0 || !hold.passes(note)) {
                expected.push_back(sequence);
            }
        }
        std::vector<std::int64_t> out(64);
        out.resize(hold.select(from, to, out));
        ASSERT_EQ(out, expected) << "round " << round << ", from " << from << " to " << to;
    }
}

TEST(PipelinedCore, AMatchingShardOpensItsOwnCommandsAndThoseForEveryShard) {
    const std::vector<std::uint8_t> routes{2, 1, stages::Route::kEveryShard, 0};
    stages::Match match{
        .matching = nullptr, .pool = nullptr, .routes = routes.data(), .route_mask = 3, .shard = 2};
    EXPECT_TRUE(match.mine(0));
    EXPECT_FALSE(match.mine(1));
    EXPECT_TRUE(match.mine(2));
    EXPECT_FALSE(match.mine(3));
    EXPECT_TRUE(match.mine(4)) << "a lap later, the same slot";

    std::array<std::int64_t, 8> own{};
    ASSERT_EQ(match.select(0, 7, own), 4U);
    EXPECT_EQ((std::array<std::int64_t, 4>{own[0], own[1], own[2], own[3]}),
              (std::array<std::int64_t, 4>{0, 2, 4, 6}));
}

TEST(PipelinedCore, StartsStopsAndRunsOneCommand) {
    PipelinedExchangeCore core;
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);

    std::vector<CommandResultCode> codes;
    core.set_results_handler([&codes](const OrderCommand& cmd, const EventPoolView&) {
        codes.push_back(cmd.result_code);
    });

    core.start();
    EXPECT_TRUE(core.running());

    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = 100;
    EXPECT_TRUE(core.await(core.submit_service(add)));

    core.stop();
    EXPECT_FALSE(core.running());

    ASSERT_EQ(codes.size(), 2U) << "the command, and the shutdown behind it";
    EXPECT_EQ(codes[0], CommandResultCode::SUCCESS);
    EXPECT_NE(core.profile(100), nullptr);
}

void open_two_accounts(PipelinedExchangeCore& core) {
    std::vector<OrderCommand> setup;
    std::int64_t transaction = 1;
    for (const auto& [uid, amount] : {std::pair<std::int64_t, std::int64_t>{100, 7'000},
                                      std::pair<std::int64_t, std::int64_t>{200, 9'000}}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        setup.push_back(add);
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kUsd;
        deposit.price = amount;
        deposit.order_id = transaction++;
        deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        setup.push_back(deposit);
    }
    ASSERT_TRUE(core.await(core.submit_service(std::span<const OrderCommand>{setup})));
}

TEST(PipelinedCore, AQueryGivenUpAfterItsWaitLeavesNothingTheNextQueryTakesForItsOwn) {
    constexpr std::int64_t kHold = 777;
    PipelinedExchangeCore core;
    std::mutex held_mutex;
    std::condition_variable held_changed;
    bool holding = false;
    bool released = false;
    core.set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::NOP || cmd.uid != kHold) {
            return;
        }
        std::unique_lock lock{held_mutex};
        holding = true;
        held_changed.notify_all();
        held_changed.wait(lock, [&] { return released; });
        holding = false;
        released = false;
    });
    core.start();
    ASSERT_NO_FATAL_FAILURE(open_two_accounts(core));

    const auto hold_results = [&] {
        OrderCommand hold{};
        hold.command = OrderCommandType::NOP;
        hold.uid = kHold;
        ASSERT_GE(core.submit_service(hold), 0);
        std::unique_lock lock{held_mutex};
        ASSERT_TRUE(held_changed.wait_for(lock, std::chrono::seconds{30}, [&] { return holding; }));
    };
    const auto release_results = [&] {
        const std::lock_guard lock{held_mutex};
        released = true;
        held_changed.notify_all();
    };
    struct LetGo {
        std::function<void()> release;
        ~LetGo() { release(); }
    };
    const LetGo let_go{release_results};

    const ReportQuery account_100{ReportType::SINGLE_USER_REPORT, 100};

    ASSERT_NO_FATAL_FAILURE(hold_results());
    core.set_query_wait(std::chrono::milliseconds{50});
    std::int64_t given_up = -1;
    EXPECT_FALSE(core.run_report_query(account_100, false, &given_up).has_value())
        << "answered past the held stage";
    ASSERT_GE(given_up, 0) << "the query was published";
    core.set_query_wait(std::chrono::nanoseconds::max());
    std::thread releaser{[&release_results] {
        std::this_thread::sleep_for(std::chrono::milliseconds{50});
        release_results();
    }};
    const std::optional<SingleUserReport> second = core.single_user_report(200);
    releaser.join();
    ASSERT_TRUE(second.has_value());
    EXPECT_TRUE(second->found);
    EXPECT_EQ(second->balances.at(kUsd), 9'000) << "the given-up query's answer, account 100's";
    ASSERT_TRUE(core.await(given_up));

    ASSERT_NO_FATAL_FAILURE(hold_results());
    core.set_query_wait(std::chrono::milliseconds{50});
    EXPECT_FALSE(core.run_report_query(account_100, false, &given_up).has_value());
    core.set_query_wait(std::chrono::nanoseconds::max());
    release_results();
    ASSERT_TRUE(core.await(given_up)) << "the given-up query, answered";
    const std::optional<SingleUserReport> third = core.single_user_report(200);
    ASSERT_TRUE(third.has_value());
    EXPECT_EQ(third->balances.at(kUsd), 9'000);
    const std::optional<SingleUserReport> own = core.single_user_report(100);
    ASSERT_TRUE(own.has_value());
    EXPECT_EQ(own->balances.at(kUsd), 7'000) << "a query not given up gets its own answer";

    core.stop();
    EXPECT_FALSE(core.failed()) << core.failure().what;
}

TEST(PipelinedCore, AReportQueryGivesTheSequenceItsLastFrameTook) {
    PipelinedExchangeCore core;
    core.start();
    ASSERT_NO_FATAL_FAILURE(open_two_accounts(core));
    OrderCommand nop{};
    nop.command = OrderCommandType::NOP;
    const std::int64_t before = core.submit_service(nop);
    ASSERT_TRUE(core.await(before));

    std::int64_t query_sequence = -1;
    const auto sections =
        core.run_report_query(ReportQuery{ReportType::STATE_HASH, 0}, false, &query_sequence);
    ASSERT_TRUE(sections.has_value());
    EXPECT_GT(query_sequence, before);
    EXPECT_EQ(core.submit_service(nop), query_sequence + 1) << "the last sequence claimed";

    std::array<std::vector<std::int64_t>, 2> seen;
    std::vector<std::thread> askers;
    for (std::size_t t = 0; t < 2; ++t) {
        askers.emplace_back([&core, &seen, t] {
            for (int i = 0; i < 50; ++i) {
                std::int64_t sequence = -1;
                if (core.run_report_query(ReportQuery{ReportType::STATE_HASH, 0}, false, &sequence)
                        .has_value()) {
                    seen[t].push_back(sequence);
                }
            }
        });
    }
    for (std::thread& asker : askers) {
        asker.join();
    }
    std::set<std::int64_t> distinct;
    for (const std::vector<std::int64_t>& one : seen) {
        EXPECT_EQ(one.size(), 50U);
        EXPECT_TRUE(std::ranges::is_sorted(one)) << "one thread's queries, in its order";
        distinct.insert(one.begin(), one.end());
    }
    EXPECT_EQ(distinct.size(), 100U) << "two queries given one sequence";
    core.stop();
}

TEST(PipelinedCore, ASnapshotAndAQueryAreStampedForTheAnswerLatency) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 1'024,
                                .journaling_enabled = true,
                                .group_commit = false,
                                .latency_sample_shift = 0}};
    core.set_storage(storage);
    core.start();
    ASSERT_NO_FATAL_FAILURE(open_two_accounts(core));
    ASSERT_EQ(core.snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(core.state_hash_report().has_value());
    ASSERT_EQ(core.snapshot(2, 1'700'000'001'000), CommandResultCode::SUCCESS);
    ASSERT_TRUE(core.single_user_report(100).has_value());
    OrderCommand nop{};
    nop.command = OrderCommandType::NOP;
    ASSERT_TRUE(core.await(core.submit_service(nop)));

    const LiveHistogram& histogram = core.answer_latency().histogram();
    EXPECT_GE(histogram.count(), 4U + 2U + 1U + 2U + 1U + 1U) << "every command is sampled";
    // 10^11 ticks is half a minute or more on any clock this runs on.
    const std::array<std::int64_t, 1> bound{std::int64_t{100'000'000'000}};
    std::array<std::uint64_t, 1> within{};
    const std::uint64_t total = histogram.cumulative(bound, within);
    EXPECT_EQ(within[0], total) << "a sample took a stamp that was not its own";
    core.stop();
}

TEST(PipelinedCore, StopIsIdempotentAndTheDestructorStops) {
    {
        PipelinedExchangeCore core;
        core.start();
        core.stop();
        core.stop();
        EXPECT_FALSE(core.running());
    }
    {
        PipelinedExchangeCore core{{}, {.matching_shards = 2, .risk_shards = 2}};
        core.start();
    }
    SUCCEED();
}

TEST(PipelinedCore, RefusesAShardCountThatIsNotAPowerOfTwo) {
    // With three shards the mask is 2, so keys whose low bits are 3 would belong to nobody.
    EXPECT_THROW((PipelinedExchangeCore{{}, {.matching_shards = 3}}), std::invalid_argument);
    EXPECT_THROW((PipelinedExchangeCore{{}, {.risk_shards = 6}}), std::invalid_argument);
    EXPECT_THROW((PipelinedExchangeCore{{}, {.matching_shards = 0}}), std::invalid_argument);
}

TEST(PipelinedCore, RefusesMoreRiskShardsThanItsNoteCanName) {
    // The shard note's seven bits reserve 126 and 127 for "every shard" and "none".
    EXPECT_THROW((PipelinedExchangeCore{{}, {.risk_shards = 128}}), std::invalid_argument);
}

TEST(PipelinedCore, TakesGroupsOf4096UnlessTheRingIsTooSmallOrASizeIsGiven) {
    const PipelinedExchangeCore standard{{}, {}};
    EXPECT_EQ(standard.pipeline_config().msgs_in_group_limit, 4'096);

    const PipelinedExchangeCore small{{}, {.ring_buffer_size = 1'024}};
    EXPECT_EQ(small.pipeline_config().msgs_in_group_limit, 256);

    const PipelinedExchangeCore large{{}, {.ring_buffer_size = 65'536}};
    EXPECT_EQ(large.pipeline_config().msgs_in_group_limit, 4'096);

    const PipelinedExchangeCore given{{}, {.msgs_in_group_limit = 256}};
    EXPECT_EQ(given.pipeline_config().msgs_in_group_limit, 256);

    EXPECT_THROW(
        (PipelinedExchangeCore{{}, {.ring_buffer_size = 1'024, .msgs_in_group_limit = 512}}),
        std::invalid_argument);
}

TEST(PipelinedCore, TakesALargerRingWithTheJournalAndGroupCommitByDefault) {
    const PipelinedExchangeCore plain{{}, {}};
    EXPECT_EQ(plain.pipeline_config().ring_buffer_size, 16'384U);

    const PipelinedExchangeCore journaled{{}, {.journaling_enabled = true}};
    EXPECT_EQ(journaled.pipeline_config().ring_buffer_size, 65'536U);
    EXPECT_EQ(journaled.pipeline_config().msgs_in_group_limit, 4'096);
    EXPECT_TRUE(journaled.pipeline_config().group_commit);
    EXPECT_EQ(journaled.pipeline_config().journal_compressors, 3U);

    const PipelinedExchangeCore given{{}, {.ring_buffer_size = 1'024, .journaling_enabled = true}};
    EXPECT_EQ(given.pipeline_config().ring_buffer_size, 1'024U);
    EXPECT_EQ(given.pipeline_config().msgs_in_group_limit, 256);
}

class Shapes : public ::testing::TestWithParam<std::pair<std::int32_t, std::int32_t>> {};

TEST_P(Shapes, MatchTheSingleThreadedCoreCommandForCommand) {
    const auto [risk_shards, matching_shards] = GetParam();
    const std::vector<OrderCommand> stream = make_stream(0xA11CE, 4'000);

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);

    std::size_t expiring_ticks = 0;
    for (std::size_t i = 0; i < stream.size() && i < oracle.size(); ++i) {
        if (stream[i].command == OrderCommandType::TIME_TICK && !oracle[i].events.empty()) {
            ++expiring_ticks;
        }
    }
    EXPECT_GT(expiring_ticks, 20U);

    Snapshot actual_state;
    std::size_t events_left = 0;
    const std::vector<Outcome> actual = run_pipelined(
        stream, actual_state, {.risk_shards = risk_shards, .matching_shards = matching_shards},
        &events_left);

    ASSERT_NO_FATAL_FAILURE(expect_same(oracle, actual, stream));
    EXPECT_EQ(actual_state, oracle_state) << "the two cores ended in different states";

    EXPECT_EQ(actual_state.profile_count, oracle_state.profile_count);
    EXPECT_EQ(actual_state.book_count, static_cast<std::size_t>(kSymbolCount));

    // About a lap's worth is still held at the end; a leak would be of the order of the whole run.
    EXPECT_LT(events_left, 4'000U) << "event pool nodes are not being recycled";
}

std::vector<OrderCommand> with_moves(const std::vector<OrderCommand>& stream,
                                     std::int32_t shards,
                                     std::uint64_t seed,
                                     std::size_t every) {
    std::mt19937_64 rng{seed};
    std::vector<OrderCommand> out;
    out.reserve(stream.size() + stream.size() / every + 1);
    for (std::size_t i = 0; i < stream.size(); ++i) {
        out.push_back(stream[i]);
        if (i % every == every - 1) {
            OrderCommand move{};
            move.command = OrderCommandType::MOVE_SYMBOL;
            move.symbol = kFirstSymbol + static_cast<std::int32_t>(rng() % kSymbolCount);
            move.size = static_cast<std::int64_t>(rng() % static_cast<std::uint64_t>(shards));
            move.timestamp = stream[i].timestamp;
            out.push_back(move);
        }
    }
    return out;
}

std::pair<std::vector<Outcome>, std::vector<OrderCommand>> without_moves(
    const std::vector<Outcome>& outcomes,
    const std::vector<OrderCommand>& stream) {
    std::pair<std::vector<Outcome>, std::vector<OrderCommand>> out;
    for (std::size_t i = 0; i < stream.size() && i < outcomes.size(); ++i) {
        if (stream[i].command != OrderCommandType::MOVE_SYMBOL) {
            out.first.push_back(outcomes[i]);
            out.second.push_back(stream[i]);
        }
    }
    return out;
}

TEST_P(Shapes, MatchTheSingleThreadedCoreWhileBooksMoveBetweenShards) {
    const auto [risk_shards, matching_shards] = GetParam();
    const std::vector<OrderCommand> stream = with_moves(make_stream(0x5EA7, 3'000), 4, 0xB00C, 25);

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);
    Snapshot actual_state;
    const std::vector<Outcome> actual = run_pipelined(
        stream, actual_state, {.risk_shards = risk_shards, .matching_shards = matching_shards});

    ASSERT_EQ(actual.size(), stream.size());
    std::size_t moved = 0;
    for (std::size_t i = 0; i < stream.size(); ++i) {
        if (stream[i].command != OrderCommandType::MOVE_SYMBOL) {
            continue;
        }
        const bool in_core = stream[i].size < matching_shards;
        EXPECT_EQ(actual[i].code,
                  in_core ? CommandResultCode::SUCCESS : CommandResultCode::MATCHING_INVALID_SHARD)
            << "command " << i;
        EXPECT_TRUE(actual[i].events.empty());
        moved += in_core && stream[i].size != 0 ? 1U : 0U;
    }
    if (matching_shards > 1) {
        EXPECT_GT(moved, 20U);
    }

    const auto [oracle_rest, stream_rest] = without_moves(oracle, stream);
    const auto [actual_rest, unused] = without_moves(actual, stream);
    ASSERT_NO_FATAL_FAILURE(expect_same(oracle_rest, actual_rest, stream_rest));
    EXPECT_EQ(actual_state, oracle_state) << "the two cores ended in different states";
}

TEST(PipelinedCore, BooksMovingBetweenShardsUnderBatchesAndASmallRingStayTheSame) {
    const std::vector<OrderCommand> stream = with_moves(make_stream(0xFA57, 3'000), 4, 0x5EED, 7);

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);
    Snapshot actual_state;
    const std::vector<Outcome> actual =
        run_pipelined(stream, actual_state,
                      {.risk_shards = 2, .matching_shards = 4, .ring_size = 128, .batch = 64});

    const auto [oracle_rest, stream_rest] = without_moves(oracle, stream);
    const auto [actual_rest, unused] = without_moves(actual, stream);
    ASSERT_NO_FATAL_FAILURE(expect_same(oracle_rest, actual_rest, stream_rest));
    EXPECT_EQ(actual_state, oracle_state);
}

TEST(PipelinedCore, AResetForgetsWhereSymbolsWereMoved) {
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 256, .matching_shards = 4, .risk_shards = 1}};
    std::vector<OrderCommand> results;
    core.set_results_handler(
        [&results](const OrderCommand& cmd, const EventPoolView&) { results.push_back(cmd); });
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }
    const auto send_all = [&core](const std::vector<OrderCommand>& commands) {
        core.start();
        std::int64_t last = -1;
        {
            testing::PipelinedFeed feed{core};
            for (const OrderCommand& cmd : commands) {
                last = feed.send(cmd);
            }
        }
        EXPECT_TRUE(core.await(last));
        core.stop();
    };

    OrderCommand move{};
    move.command = OrderCommandType::MOVE_SYMBOL;
    move.symbol = kFirstSymbol; // its bits say shard 0
    move.size = 2;
    OrderCommand reset{};
    reset.command = OrderCommandType::RESET;
    send_all({move, reset});

    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = 100;
    OrderCommand deposit{};
    deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
    deposit.uid = 100;
    deposit.symbol = kXbt;
    deposit.price = 2'000'000;
    deposit.order_id = 1;
    deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    OrderCommand place{};
    place.command = OrderCommandType::PLACE_ORDER;
    place.uid = 100;
    place.symbol = kFirstSymbol;
    place.order_id = 1;
    place.action = OrderAction::ASK;
    place.order_type = OrderType::GTC;
    place.price = 1'000;
    place.size = 1;
    results.clear();
    send_all({add, deposit, place});

    ASSERT_GE(results.size(), 3U);
    EXPECT_EQ(results[2].command, OrderCommandType::PLACE_ORDER);
    EXPECT_EQ(results[2].result_code, CommandResultCode::SUCCESS);
    EXPECT_NE(core.book(kFirstSymbol), nullptr);
}

TEST(PipelinedCore, AMoveToNoShardOrOfNoSymbolChangesNothing) {
    std::vector<OrderCommand> stream = make_stream(0x0DD, 400);
    for (const auto& [symbol, shard] : {std::pair<std::int32_t, std::int64_t>{kFirstSymbol, 4},
                                        {kFirstSymbol + 1, -1},
                                        {-5, 1}}) {
        OrderCommand move{};
        move.command = OrderCommandType::MOVE_SYMBOL;
        move.symbol = symbol;
        move.size = shard;
        stream.insert(stream.begin() + 60, move);
    }

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);
    Snapshot actual_state;
    const std::vector<Outcome> actual =
        run_pipelined(stream, actual_state, {.risk_shards = 1, .matching_shards = 4});
    ASSERT_EQ(actual.size(), stream.size());
    EXPECT_EQ(actual[60].code, CommandResultCode::INVALID_SYMBOL);
    EXPECT_EQ(actual[61].code, CommandResultCode::MATCHING_INVALID_SHARD);
    EXPECT_EQ(actual[62].code, CommandResultCode::MATCHING_INVALID_SHARD);
    ASSERT_NO_FATAL_FAILURE(expect_same(oracle, actual, stream));
    EXPECT_EQ(actual_state, oracle_state);
}

INSTANTIATE_TEST_SUITE_P(RiskByMatching,
                         Shapes,
                         ::testing::Values(std::pair{1, 1},
                                           std::pair{1, 2},
                                           std::pair{1, 4},
                                           std::pair{2, 1},
                                           std::pair{2, 2},
                                           std::pair{2, 4}));

TEST(PipelinedCore, MatchesTheOracleUnderEveryWaitStrategy) {
    const std::vector<OrderCommand> stream = make_stream(0xBEE, 1'500);

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);

    for (const CoreWaitStrategy strategy :
         {CoreWaitStrategy::BLOCKING, CoreWaitStrategy::YIELDING, CoreWaitStrategy::BUSY_SPIN}) {
        Snapshot actual_state;
        const std::vector<Outcome> actual = run_pipelined(
            stream, actual_state,
            {.risk_shards = 2, .matching_shards = 2, .ring_size = 128, .strategy = strategy});
        ASSERT_NO_FATAL_FAILURE(expect_same(oracle, actual, stream)) << name(strategy);
        EXPECT_EQ(actual_state, oracle_state) << name(strategy);
    }
}

TEST(PipelinedCore, ATinyRingForcesBackPressureAndChangesNothing) {
    const std::vector<OrderCommand> stream = make_stream(0xF00D, 4'000);

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);

    Snapshot actual_state;
    const std::vector<Outcome> actual = run_pipelined(
        stream, actual_state, {.risk_shards = 2, .matching_shards = 4, .ring_size = 16});

    ASSERT_NO_FATAL_FAILURE(expect_same(oracle, actual, stream));
    EXPECT_EQ(actual_state, oracle_state);
}

TEST(PipelinedCore, CommandsSubmittedInBatchesGiveTheSameAnswers) {
    const std::vector<OrderCommand> stream = make_stream(0xBA7C, 3'000);

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);

    for (const PipelineShape shape : {
             PipelineShape{.risk_shards = 2, .matching_shards = 4, .ring_size = 16, .batch = 7},
             PipelineShape{.ring_size = 256, .batch = 37},
             PipelineShape{.risk_shards = 2, .matching_shards = 2, .ring_size = 1024, .batch = 200},
             PipelineShape{.ring_size = 16, .batch = 200},
         }) {
        Snapshot actual_state;
        const std::vector<Outcome> actual = run_pipelined(stream, actual_state, shape);
        ASSERT_NO_FATAL_FAILURE(expect_same(oracle, actual, stream)) << shape.batch;
        EXPECT_EQ(actual_state, oracle_state) << shape.batch;
    }
}

TEST(PipelinedCore, ABatchIsRefusedWholeIfOneCommandIsNotTheEntrysToSend) {
    PipelinedExchangeCore core;
    std::vector<std::int64_t> delivered;
    core.set_results_handler([&delivered](const OrderCommand& cmd, const EventPoolView&) {
        delivered.push_back(cmd.uid);
    });
    core.start();

    std::vector<OrderCommand> batch(3);
    for (std::size_t i = 0; i < batch.size(); ++i) {
        batch[i].command = OrderCommandType::PLACE_ORDER;
        batch[i].uid = 10 + static_cast<std::int64_t>(i);
    }
    batch[1].command = OrderCommandType::ADD_USER;
    EXPECT_EQ(core.submit_client(std::span<const OrderCommand>{batch}),
              PipelinedExchangeCore::kNotPermitted);

    batch[1].command = OrderCommandType::PERSIST_STATE_RISK;
    EXPECT_EQ(core.submit_service(std::span<const OrderCommand>{batch}),
              PipelinedExchangeCore::kNotPermitted);
    EXPECT_EQ(core.submit_service(std::span<const OrderCommand>{}),
              PipelinedExchangeCore::kRefused);

    batch[1].command = OrderCommandType::ADD_USER;
    const std::int64_t first = core.submit_service(std::span<const OrderCommand>{batch});
    EXPECT_EQ(first, 2) << "the sequence of the last command, and nothing claimed before it";
    batch[1].command = OrderCommandType::PLACE_ORDER;
    EXPECT_EQ(core.submit_client(std::span<const OrderCommand>{batch}), 5);
    ASSERT_TRUE(core.await(5));
    core.stop();

    EXPECT_EQ(delivered, (std::vector<std::int64_t>{10, 11, 12, 10, 11, 12, 0}))
        << "two batches, then the shutdown";
}

TEST(PipelinedCore, RunsFromTwoProducersAreNeverInterleaved) {
    PipelinedExchangeCore core{{}, {.ring_buffer_size = 1024}};
    std::vector<std::int64_t> delivered;
    core.set_results_handler([&delivered](const OrderCommand& cmd, const EventPoolView&) {
        delivered.push_back(cmd.uid);
    });
    core.start();

    constexpr std::int64_t kBatches = 300;
    constexpr std::size_t kRun = 8;
    std::vector<std::thread> producers;
    std::vector<std::int64_t> last(2, -1);
    for (std::int64_t p = 0; p < 2; ++p) {
        producers.emplace_back([&core, &last, p] {
            std::vector<OrderCommand> batch(kRun);
            for (std::int64_t b = 0; b < kBatches; ++b) {
                for (std::size_t i = 0; i < kRun; ++i) {
                    batch[i].command = OrderCommandType::NOP;
                    batch[i].uid = (p + 1) * 1'000'000 + b * 100 + static_cast<std::int64_t>(i);
                }
                last[static_cast<std::size_t>(p)] =
                    core.submit_service(std::span<const OrderCommand>{batch});
            }
        });
    }
    for (std::thread& producer : producers) {
        producer.join();
    }
    ASSERT_TRUE(core.await(std::max(last[0], last[1])));
    core.stop();

    ASSERT_EQ(delivered.size(), 2 * kBatches * kRun + 1);
    std::vector<std::int64_t> next_batch{0, 0};
    for (std::size_t at = 0; at + kRun <= delivered.size(); at += kRun) {
        const std::int64_t producer = delivered[at] / 1'000'000 - 1;
        ASSERT_TRUE(producer == 0 || producer == 1) << at;
        const std::int64_t base =
            (producer + 1) * 1'000'000 + next_batch[static_cast<std::size_t>(producer)] * 100;
        for (std::size_t i = 0; i < kRun; ++i) {
            ASSERT_EQ(delivered[at + i], base + static_cast<std::int64_t>(i)) << "at " << at + i;
        }
        ++next_batch[static_cast<std::size_t>(producer)];
    }
}

TEST(PipelinedCore, TheSameInputTwiceGivesTheSameStateAndTheSameEvents) {
    const std::vector<OrderCommand> stream = make_stream(0xD37, 3'000);

    Snapshot first_state;
    const std::vector<Outcome> first = run_pipelined(
        stream, first_state, {.risk_shards = 1, .matching_shards = 1, .ring_size = 64});

    Snapshot second_state;
    const std::vector<Outcome> second = run_pipelined(stream, second_state,
                                                      {.risk_shards = 2,
                                                       .matching_shards = 4,
                                                       .ring_size = 1'024,
                                                       .strategy = CoreWaitStrategy::YIELDING});

    ASSERT_NO_FATAL_FAILURE(expect_same(first, second, stream));
    EXPECT_EQ(second_state, first_state);
}

TEST_P(Shapes, AnswerAReportQueryTheSameWayTheSingleThreadedCoreDoes) {
    const auto [risk_shards, matching_shards] = GetParam();
    const std::vector<OrderCommand> stream = make_stream(0xC0DE, 1'200);

    ExchangeCore oracle;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_EQ(oracle.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }

    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 256,
                                .matching_shards = matching_shards,
                                .risk_shards = risk_shards,
                                .msgs_in_group_limit = 64}};
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }

    core.start();
    std::int64_t last = -1;
    {
        testing::SyncFeed oracle_feed{oracle};
        testing::PipelinedFeed feed{core};
        for (const OrderCommand& cmd : stream) {
            oracle_feed.send(cmd);
            last = feed.send(cmd);
        }
    }
    ASSERT_TRUE(core.await(last));

    const auto expected_total = oracle.total_balance_report();
    const auto actual_total = core.total_balance_report();
    ASSERT_TRUE(expected_total.has_value());
    ASSERT_TRUE(actual_total.has_value());
    EXPECT_EQ(actual_total->account_balances, expected_total->account_balances);
    EXPECT_EQ(actual_total->orders_balances, expected_total->orders_balances);
    EXPECT_EQ(actual_total->fees, expected_total->fees);
    EXPECT_EQ(actual_total->adjustments, expected_total->adjustments);
    EXPECT_EQ(actual_total->suspends, expected_total->suspends);
    EXPECT_TRUE(actual_total->identity_holds())
        << "the balance identity does not close over the merged shards";

    for (const std::int64_t uid : {std::int64_t{100}, std::int64_t{105}, std::int64_t{111}}) {
        const auto expected = oracle.single_user_report(uid);
        const auto actual = core.single_user_report(uid);
        ASSERT_TRUE(expected.has_value());
        ASSERT_TRUE(actual.has_value());
        EXPECT_EQ(actual->found, expected->found) << "uid " << uid;
        EXPECT_EQ(actual->balances, expected->balances) << "uid " << uid;
        EXPECT_EQ(actual->orders, expected->orders) << "uid " << uid;
        EXPECT_EQ(actual->positions, expected->positions) << "uid " << uid;
    }

    const auto hashes = core.state_hash_report();
    ASSERT_TRUE(hashes.has_value());
    EXPECT_EQ(hashes->hashes.size(), static_cast<std::size_t>(3 * risk_shards + matching_shards));

    const auto again = core.state_hash_report();
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->hashes, hashes->hashes);

    core.stop();
    EXPECT_FALSE(core.failed()) << core.failure().what;
    EXPECT_TRUE(core.validate_internal_state());
}

} // namespace
} // namespace oeme::core
