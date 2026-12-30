// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/core_command.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/pipeline/pipeline_stages.hpp"
#include "oeme/core/disruptor/ring_buffer.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <cstdint>
#include <stdexcept>
#include <span>
#include <string>
#include <utility>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

using namespace std::chrono_literals;

constexpr WaitSpec busy(int spin_limit = 8) {
    return WaitSpec{.strategy = CoreWaitStrategy::BUSY_SPIN, .spin_limit = spin_limit};
}

struct TestRing : RingBuffer<CoreCommand> {
    explicit TestRing(std::size_t capacity)
        : RingBuffer<CoreCommand>{capacity}, arena{&(*this)[0], this->capacity()} {}
    CommandArena arena;
};

struct GroupFollower {
    std::int64_t group = 0;
    std::int64_t operator()(const CoreCommand& cmd) {
        if (cmd.group_starts()) {
            group = cmd.events_group();
        }
        return group;
    }
};

template <typename Fill>
std::int64_t emit(RingBuffer<CoreCommand>& ring, Fill&& fill) {
    const std::int64_t sequence = ring.sequencer().next();
    CoreCommand& cmd = ring[sequence];
    cmd = CoreCommand{};
    fill(cmd);
    ring.sequencer().publish(sequence);
    return sequence;
}

template <typename Predicate>
bool wait_until(Predicate predicate, std::chrono::milliseconds limit = 2s) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::yield();
    }
    return predicate();
}

TEST(BatchStage, ProcessesEveryCommandOnceInSequenceOrder) {
    TestRing ring{64};
    std::vector<std::int64_t> seen;

    BatchProcessor stage{ring, {}, busy(), [&](std::int64_t sequence, CoreCommand& cmd, bool) {
                             seen.push_back(sequence);
                             cmd.result_code = CommandResultCode::SUCCESS;
                         }};
    ring.sequencer().add_gating_sequence(stage.sequence());

    for (int i = 0; i < 20; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 19; }));
    stage.halt();
    thread.join();

    ASSERT_EQ(seen.size(), 20U);
    for (std::int64_t i = 0; i < 20; ++i) {
        EXPECT_EQ(seen[static_cast<std::size_t>(i)], i);
    }
    EXPECT_EQ(ring[7].result_code, CommandResultCode::SUCCESS);
    EXPECT_FALSE(stage.failure().failed);
}

TEST(BatchStage, AHandlerThatLooksAheadIsShownTheCommandsToCome) {
    std::vector<std::string> seen;
    struct LookingAhead {
        std::vector<std::string>* seen;
        void operator()(std::int64_t, CoreCommand& cmd, bool) const {
            seen->push_back("H" + std::to_string(cmd.order_id));
        }
        void prefetch_far(const CoreCommand& cmd) const {
            seen->push_back("F" + std::to_string(cmd.order_id));
        }
        void prefetch_near(const CoreCommand& cmd) const {
            seen->push_back("N" + std::to_string(cmd.order_id));
        }
    };

    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), LookingAhead{&seen}};
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 10; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = 100 + i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 9; }));
    stage.halt();
    thread.join();

    std::vector<std::string> expected;
    for (std::int64_t at = 0; at < 10; ++at) {
        if (at + 4 <= 9) {
            expected.push_back("F" + std::to_string(100 + at + 4));
        }
        if (at + 2 <= 9) {
            expected.push_back("N" + std::to_string(100 + at + 2));
        }
        expected.push_back("H" + std::to_string(100 + at));
    }
    EXPECT_EQ(seen, expected);
}

TEST(BatchStage, AHandlerThatAsksIsToldTheSequenceOfEachCommandAhead) {
    std::vector<std::string> seen;
    struct LookingAhead {
        std::vector<std::string>* seen;
        void operator()(std::int64_t sequence, CoreCommand&, bool) const {
            seen->push_back("H" + std::to_string(sequence));
        }
        void prefetch_far(std::int64_t sequence, const CoreCommand& cmd) const {
            seen->push_back("F" + std::to_string(sequence) + ":" + std::to_string(cmd.order_id));
        }
        void prefetch_near(std::int64_t sequence, const CoreCommand& cmd) const {
            seen->push_back("N" + std::to_string(sequence) + ":" + std::to_string(cmd.order_id));
        }
    };

    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), LookingAhead{&seen}};
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 10; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = 100 + i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 9; }));
    stage.halt();
    thread.join();

    std::vector<std::string> expected;
    for (std::int64_t at = 0; at < 10; ++at) {
        if (at + 4 <= 9) {
            expected.push_back("F" + std::to_string(at + 4) + ":" + std::to_string(100 + at + 4));
        }
        if (at + 2 <= 9) {
            expected.push_back("N" + std::to_string(at + 2) + ":" + std::to_string(100 + at + 2));
        }
        expected.push_back("H" + std::to_string(at));
    }
    EXPECT_EQ(seen, expected);
}

struct EveryThird {
    std::vector<std::string>* seen;
    bool picks = true;
    std::int64_t throws_on = -1;
    std::int64_t* widest = nullptr;
    const Sequence* const* progress = nullptr;
    std::int64_t* progress_at_watched = nullptr;
    std::int64_t watched = 39;
    std::int64_t stride = 3;
    std::int64_t phase = 0;
    static constexpr bool kReleaseWithinBatch = true;
    [[nodiscard]] bool selective() const { return picks; }
    std::size_t select(std::int64_t from, std::int64_t to, std::span<std::int64_t> out) const {
        if (widest != nullptr) {
            *widest = std::max(*widest, to - from + 1);
        }
        EXPECT_LE(static_cast<std::size_t>(to - from + 1), out.size())
            << "more than there is room for";
        std::size_t count = 0;
        for (std::int64_t s = from; s <= to; ++s) {
            if (s % stride == phase) {
                out[count++] = s;
            }
        }
        return count;
    }
    void passing(std::int64_t from, std::int64_t to) const {
        seen->push_back("P" + std::to_string(from) + "-" + std::to_string(to));
    }
    void operator()(std::int64_t sequence, CoreCommand& cmd, bool end_of_batch) const {
        if (sequence == throws_on) {
            throw std::runtime_error{"picked and refused"};
        }
        if (sequence == watched && progress != nullptr && progress_at_watched != nullptr) {
            *progress_at_watched = (*progress)->get();
        }
        seen->push_back("H" + std::to_string(sequence) + ":" + std::to_string(cmd.order_id)
                        + (end_of_batch ? "*" : ""));
    }
    void prefetch_far(std::int64_t sequence, const CoreCommand&) const {
        seen->push_back("F" + std::to_string(sequence));
    }
    void prefetch_near(std::int64_t sequence, const CoreCommand&) const {
        seen->push_back("N" + std::to_string(sequence));
    }
    void prefetch_close(std::int64_t sequence, const CoreCommand&) const {
        seen->push_back("C" + std::to_string(sequence));
    }
    void prefetch_closest(std::int64_t sequence, const CoreCommand&) const {
        seen->push_back("X" + std::to_string(sequence));
    }
};

TEST(BatchStage, AHandlerThatPicksItsCommandsIsHandedThoseAloneAndToldOfEveryOther) {
    std::vector<std::string> seen;
    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), EveryThird{&seen}};
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 13; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = 100 + i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 12; }));
    stage.halt();
    thread.join();

    const std::vector<std::string> expected{"P0-0", "C12",    "X6",     "H0:100",  "P1-3",
                                            "X9",   "H3:103", "P4-6",   "X12",     "H6:106",
                                            "P7-9", "H9:109", "P10-12", "H12:112*"};
    EXPECT_EQ(seen, expected);
}

TEST(BatchStage, AHandlerThatPicksItsCommandsReleasesALongBatchAsItGoes) {
    std::vector<std::string> seen;
    const Sequence* progress = nullptr;
    std::int64_t at_39 = -100;
    TestRing ring{64};
    BatchProcessor stage{
        ring,
        {},
        busy(),
        EveryThird{.seen = &seen, .progress = &progress, .progress_at_watched = &at_39}};
    progress = &stage.sequence();
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 50; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 49; }));
    stage.halt();
    thread.join();

    EXPECT_GE(at_39, 31) << "released past the boundary at 32 before 39 was handled";
    EXPECT_LE(at_39, 38);
}

TEST(BatchStage, AHandlerThatPicksItsCommandsFailsOnTheCommandThatThrew) {
    std::vector<std::string> seen;
    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), EveryThird{.seen = &seen, .throws_on = 6}};
    std::atomic<std::int64_t> first_failed{8};
    stage.share_failures(&first_failed);
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 10; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = i; });
    }

    std::thread thread{[&] { stage.run(); }};
    thread.join();

    EXPECT_TRUE(stage.failure().failed);
    EXPECT_EQ(stage.failure().sequence, 6);
    EXPECT_EQ(first_failed.load(), 6) << "the results stage would answer what follows it";
    EXPECT_EQ(stage.failure().what, "picked and refused");
}

TEST(BatchStage, AFailureAfterOneAlreadyNotedLeavesTheEarlierInPlace) {
    std::vector<std::string> seen;
    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), EveryThird{.seen = &seen, .throws_on = 6}};
    std::atomic<std::int64_t> first_failed{2};
    stage.share_failures(&first_failed);
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 10; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = i; });
    }

    std::thread thread{[&] { stage.run(); }};
    thread.join();

    EXPECT_EQ(stage.failure().sequence, 6);
    EXPECT_EQ(first_failed.load(), 2) << "the results stage would answer from the later failure on";
}

TEST(BatchStage, AHandlerThatPicksItsCommandsLooksOverAWindowAtATime) {
    using Stage = BatchProcessor<EveryThird>;
    std::vector<std::string> seen;
    std::int64_t widest = 0;
    TestRing ring{1024};
    Stage stage{ring, {}, busy(), EveryThird{.seen = &seen, .widest = &widest}};
    ring.sequencer().add_gating_sequence(stage.sequence());
    const std::int64_t total = 9 * Stage::kSelectWindow + 5;
    for (std::int64_t i = 0; i < total; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == total - 1; }));
    stage.halt();
    thread.join();

    std::int64_t passed_to = -1;
    std::int64_t handled = 0;
    std::map<std::string, std::int64_t> looked;
    for (const std::string& line : seen) {
        if (line[0] == 'P') {
            const std::size_t dash = line.find('-');
            const std::int64_t from = std::stoll(line.substr(1, dash - 1));
            const std::int64_t to = std::stoll(line.substr(dash + 1));
            EXPECT_EQ(from, passed_to + 1) << line;
            passed_to = to;
        } else if (line[0] == 'H') {
            EXPECT_EQ(line.substr(1, line.find(':') - 1), std::to_string(3 * handled)) << line;
            ++handled;
        } else {
            EXPECT_TRUE(looked.emplace(line, handled).second) << "looked at twice: " << line;
        }
    }
    EXPECT_EQ(passed_to, total - 1);
    EXPECT_EQ(handled, (total + 2) / 3);
    EXPECT_EQ(widest, Stage::kSelectWindow) << "a whole window at a time, and no more";
    EXPECT_FALSE(stage.failure().failed);

    const std::vector<std::pair<char, std::int64_t>> looks{{'F', 8}, {'N', 6}, {'C', 4}, {'X', 2}};
    for (std::int64_t k = 0; k < handled; ++k) {
        for (const auto& [look, distance] : looks) {
            const std::string name = look + std::to_string(3 * k);
            if (k < distance) {
                EXPECT_EQ(looked.count(name), 0U) << name << ": nothing comes before the first";
            } else {
                ASSERT_EQ(looked.count(name), 1U) << name;
                EXPECT_EQ(looked.at(name), k - distance) << name;
            }
        }
    }
    EXPECT_EQ(looked.size(), static_cast<std::size_t>(4 * handled - (8 + 6 + 4 + 2)));
}

TEST(BatchStage, AHandlerThatPicksFewCommandsPassesWhatItLookedOverWithNothingWaiting) {
    std::vector<std::string> seen;
    const Sequence* progress = nullptr;
    std::int64_t at_99 = -100;
    TestRing ring{256};
    using Stage = BatchProcessor<EveryThird>;
    static_assert(Stage::kSelectWindow == 64, "the expectations below are for windows of 64");
    Stage stage{ring,
                {},
                busy(),
                EveryThird{.seen = &seen,
                           .progress = &progress,
                           .progress_at_watched = &at_99,
                           .watched = 99,
                           .stride = 100,
                           .phase = 99}};
    progress = &stage.sequence();
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 250; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 249; }));
    stage.halt();
    thread.join();

    const std::vector<std::string> expected{"P0-63",    "P64-99",   "H99:99",
                                            "P100-199", "H199:199", "P200-249"};
    EXPECT_EQ(seen, expected);
    EXPECT_EQ(at_99, 63) << "the first window went out before 99 was handled";
}

TEST(BatchStage, AHandlerThatChoosesNotToPickIsHandedEveryCommand) {
    std::vector<std::string> seen;
    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), EveryThird{.seen = &seen, .picks = false}};
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int64_t i = 0; i < 4; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = 100 + i; });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 3; }));
    stage.halt();
    thread.join();

    const std::vector<std::string> expected{"X2",     "P0-0", "H0:100", "X3",   "P1-1",
                                            "H1:101", "P2-2", "H2:102", "P3-3", "H3:103*"};
    EXPECT_EQ(seen, expected);
}

TEST(BatchStage, PublishesOncePerBatchRatherThanPerMessage) {
    TestRing ring{64};

    std::atomic<bool> inside{false};
    std::atomic<bool> release{false};
    std::atomic<std::int64_t> seen_mid_batch{-99};

    BatchProcessor stage{ring, {}, busy(), [&](std::int64_t sequence, CoreCommand&, bool) {
                             if (sequence == 5) {
                                 inside.store(true, std::memory_order_release);
                                 while (!release.load(std::memory_order_acquire)) {
                                     std::this_thread::yield();
                                 }
                             }
                         }};
    ring.sequencer().add_gating_sequence(stage.sequence());

    for (int i = 0; i < 10; ++i) {
        emit(ring, [](CoreCommand&) {});
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return inside.load(std::memory_order_acquire); }));
    seen_mid_batch.store(stage.sequence().get(), std::memory_order_release);
    release.store(true, std::memory_order_release);

    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 9; }));
    stage.halt();
    thread.join();

    EXPECT_EQ(seen_mid_batch.load(std::memory_order_acquire), Sequence::kInitial)
        << "five commands were already handled and none of them had been published";
}

struct Recording {
    const Sequence** stage;
    std::vector<std::int64_t>* published_at;
    void operator()(std::int64_t, CoreCommand&, bool) const {
        published_at->push_back((*stage)->get());
    }
};

template <bool Releases>
struct RecordingThatSays : Recording {
    static constexpr bool kReleaseWithinBatch = Releases;
};

template <typename Handler>
std::vector<std::int64_t> published_while_handling(int commands) {
    TestRing ring{64};
    std::vector<std::int64_t> published_at;
    const Sequence* stage_sequence = nullptr;
    Handler handler{};
    handler.stage = &stage_sequence;
    handler.published_at = &published_at;
    BatchProcessor stage{ring, {}, busy(), handler};
    stage_sequence = &stage.sequence();
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (int i = 0; i < commands; ++i) {
        emit(ring, [](CoreCommand&) {});
    }

    std::thread thread{[&] { stage.run(); }};
    EXPECT_TRUE(wait_until([&] { return stage.sequence().get() == commands - 1; }));
    stage.halt();
    thread.join();
    return published_at;
}

TEST(BatchStage, AHandlerDoneWithEachCommandHasThemReleasedEverySixteen) {
    const std::vector<std::int64_t> published_at =
        published_while_handling<RecordingThatSays<true>>(40);
    ASSERT_EQ(published_at.size(), 40U);
    EXPECT_EQ(published_at[15], Sequence::kInitial) << "nothing released before sixteen";
    EXPECT_EQ(published_at[16], 15) << "the first sixteen released together";
    EXPECT_EQ(published_at[31], 15) << "and not one at a time after them";
    EXPECT_EQ(published_at[32], 31);
    EXPECT_EQ(published_at[39], 31);
}

TEST(BatchStage, AHandlerThatSaysItIsNotDoneHasTheBatchReleasedOnlyAtItsEnd) {
    const std::vector<std::int64_t> published_at =
        published_while_handling<RecordingThatSays<false>>(40);
    ASSERT_EQ(published_at.size(), 40U);
    EXPECT_EQ(published_at[39], Sequence::kInitial);
}

TEST(BatchStage, AHandlerThatSaysNothingHasTheBatchReleasedOnlyAtItsEnd) {
    const std::vector<std::int64_t> published_at = published_while_handling<Recording>(40);
    ASSERT_EQ(published_at.size(), 40U);
    EXPECT_EQ(published_at[39], Sequence::kInitial);
}

TEST(BatchStage, AThrowingHandlerStopsTheStageAndSaysWhere) {
    TestRing ring{64};

    BatchProcessor stage{ring, {}, busy(), [](std::int64_t sequence, CoreCommand&, bool) {
                             if (sequence == 3) {
                                 throw std::runtime_error{"handler said no"};
                             }
                         }};
    ring.sequencer().add_gating_sequence(stage.sequence());

    for (int i = 0; i < 10; ++i) {
        emit(ring, [](CoreCommand&) {});
    }

    std::thread thread{[&] { stage.run(); }};
    thread.join();

    EXPECT_TRUE(stage.failure().failed);
    EXPECT_EQ(stage.failure().sequence, 3);
    EXPECT_EQ(stage.failure().what, "handler said no");
    EXPECT_EQ(stage.sequence().get(), 3);
    EXPECT_FALSE(stage.running());
}

TEST(BatchStage, HaltStopsALoopThatHasNothingToDo) {
    TestRing ring{64};
    BatchProcessor stage{ring, {}, busy(), [](std::int64_t, CoreCommand&, bool) {}};
    ring.sequencer().add_gating_sequence(stage.sequence());

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.running(); }));
    stage.halt();
    thread.join();
    EXPECT_FALSE(stage.running());
}

struct RecycleLog {
    std::vector<EventRef> chains;
    void operator()(CoreCommand& cmd) {
        chains.push_back(cmd.matcher_event);
        cmd.matcher_event = kNoEvent;
    }
};

class Grouping : public ::testing::Test {
protected:
    TestRing ring{1024};
    RecycleLog recycled;
    std::size_t next_ = 0;
    std::size_t first_ = 0;

    using Stage = GroupingProcessor<std::reference_wrapper<RecycleLog>>;

    Stage make(typename Stage::Config config = {}) {
        first_ = next_;
        return Stage{ring, {}, busy(), config, std::ref(recycled)};
    }

    CoreCommand& command(OrderCommandType type, std::int32_t symbol = 1) {
        CoreCommand& cmd = ring[static_cast<std::int64_t>(next_++)];
        cmd = CoreCommand{};
        cmd.command = type;
        cmd.symbol = symbol;
        return cmd;
    }

    std::int64_t group(const CoreCommand& cmd) {
        GroupFollower follow;
        std::int64_t found = 0;
        for (std::size_t i = first_; i < next_; ++i) {
            const CoreCommand& at = ring[static_cast<std::int64_t>(i)];
            found = follow(at);
            if (&at == &cmd) {
                return found;
            }
        }
        ADD_FAILURE() << "not a command of this stage's";
        return found;
    }
};

TEST_F(Grouping, ConsecutiveCommandsShareAGroup) {
    Stage stage = make();
    CoreCommand& a = command(OrderCommandType::PLACE_ORDER);
    CoreCommand& b = command(OrderCommandType::CANCEL_ORDER);

    stage.assign(a);
    stage.assign(b);

    EXPECT_EQ(group(a), 0);
    EXPECT_EQ(group(b), 0);
}

TEST_F(Grouping, ANewGroupStartsAfterTheLimit) {
    Stage stage = make({.msgs_in_group_limit = 3});

    std::vector<std::int64_t> groups;
    for (int i = 0; i < 7; ++i) {
        CoreCommand& cmd = command(OrderCommandType::PLACE_ORDER);
        stage.assign(cmd);
        groups.push_back(group(cmd));
    }

    EXPECT_EQ(groups, (std::vector<std::int64_t>{0, 0, 0, 1, 1, 1, 2}));
}

TEST_F(Grouping, PersistStateRiskIsNotAllowedToCloseAGroup) {
    Stage stage = make({.msgs_in_group_limit = 2});

    CoreCommand& first = command(OrderCommandType::PLACE_ORDER);
    CoreCommand& persist = command(OrderCommandType::PERSIST_STATE_RISK);
    CoreCommand& after = command(OrderCommandType::PLACE_ORDER);

    stage.assign(first);
    stage.assign(persist);
    stage.assign(after);

    EXPECT_EQ(group(first), 0);
    EXPECT_EQ(group(persist), 0);
    EXPECT_EQ(group(after), 0) << "the limit was reached on the persist, and skipped";
}

TEST_F(Grouping, SomeCommandsOpenAGroupBeforeThemselves) {
    for (const OrderCommandType type :
         {OrderCommandType::RESET, OrderCommandType::PERSIST_STATE_MATCHING,
          OrderCommandType::GROUPING_CONTROL}) {
        Stage stage = make();
        CoreCommand& before = command(OrderCommandType::PLACE_ORDER);
        CoreCommand& boundary = command(type);
        boundary.order_id = 1;
        CoreCommand& after = command(OrderCommandType::PLACE_ORDER);

        stage.assign(before);
        stage.assign(boundary);
        stage.assign(after);

        EXPECT_EQ(group(before), 0) << name(type);
        EXPECT_EQ(group(boundary), 1) << name(type) << " starts its own group";
        EXPECT_EQ(group(after), 1) << name(type) << " does not close it";
    }
}

TEST_F(Grouping, OnlyAGlobalBinaryCommandOpensAGroup) {
    for (const OrderCommandType type :
         {OrderCommandType::BINARY_DATA_COMMAND, OrderCommandType::BINARY_DATA_QUERY}) {
        Stage local = make();
        CoreCommand& before = command(OrderCommandType::PLACE_ORDER);
        CoreCommand& addressed = command(type, /*symbol=*/7);
        local.assign(before);
        local.assign(addressed);
        EXPECT_EQ(group(addressed), 0) << name(type) << " for one shard is ordinary";

        Stage global = make();
        CoreCommand& before_global = command(OrderCommandType::PLACE_ORDER);
        CoreCommand& broadcast = command(type, /*symbol=*/-1);
        global.assign(before_global);
        global.assign(broadcast);
        EXPECT_EQ(group(broadcast), 1) << name(type) << " for every shard is a boundary";
    }
}

TEST_F(Grouping, GroupingControlTogglesAndReportsSuccess) {
    Stage stage = make();

    CoreCommand& off = command(OrderCommandType::GROUPING_CONTROL);
    off.order_id = 0;
    stage.assign(off);
    EXPECT_EQ(off.result_code, CommandResultCode::SUCCESS);
    EXPECT_FALSE(stage.grouping_enabled());

    CoreCommand& alone = command(OrderCommandType::PLACE_ORDER);
    alone.start_group(99);
    stage.assign(alone);
    EXPECT_EQ(group(alone), group(off) + 1)
        << "while grouping is off every command is a group of its own, never what "
           "the slot held before";

    CoreCommand& on = command(OrderCommandType::GROUPING_CONTROL);
    on.order_id = 1;
    stage.assign(on);
    EXPECT_TRUE(stage.grouping_enabled());
    EXPECT_EQ(on.result_code, CommandResultCode::SUCCESS);
}

TEST_F(Grouping, ClearsWhatThePreviousLapLeftInTheSlot) {
    Stage stage = make();

    L2MarketData stale;
    CoreCommand& cmd = command(OrderCommandType::PLACE_ORDER);
    cmd.matcher_event = 41;
    cmd.set_market_data(&stale);

    stage.assign(cmd);

    EXPECT_EQ(cmd.matcher_event, kNoEvent);
    EXPECT_EQ(cmd.market_data(), nullptr);
    ASSERT_EQ(recycled.chains.size(), 1U);
    EXPECT_EQ(recycled.chains[0], 41U) << "and the chain was handed back, not dropped";
}

TEST_F(Grouping, RecyclesEvenWhileGroupingIsDisabled) {
    Stage stage = make();

    CoreCommand& off = command(OrderCommandType::GROUPING_CONTROL);
    off.order_id = 0;
    stage.assign(off);
    recycled.chains.clear();

    L2MarketData stale;
    CoreCommand& cmd = command(OrderCommandType::PLACE_ORDER);
    cmd.matcher_event = 7;
    cmd.set_market_data(&stale);
    stage.assign(cmd);

    EXPECT_EQ(cmd.matcher_event, kNoEvent);
    EXPECT_EQ(cmd.market_data(), nullptr) << "a stale snapshot is stale either way";
    ASSERT_EQ(recycled.chains.size(), 1U);
    EXPECT_EQ(recycled.chains[0], 7U);
}

TEST_F(Grouping, WithGroupingDisabledEveryCommandIsItsOwnGroup) {
    Stage stage = make();

    CoreCommand& off = command(OrderCommandType::GROUPING_CONTROL);
    off.order_id = 0;
    stage.assign(off);

    std::vector<std::int64_t> groups;
    for (int i = 0; i < 4; ++i) {
        CoreCommand& cmd = command(OrderCommandType::PLACE_ORDER);
        cmd.flags = CoreCommand::kL2Requested;
        stage.assign(cmd);
        groups.push_back(group(cmd));
        EXPECT_EQ(cmd.service_flags(), 0) << "a stale L2 request is not carried over";
    }

    for (std::size_t i = 0; i < groups.size(); ++i) {
        EXPECT_GT(groups[i], i == 0 ? group(off) : groups[i - 1]) << "command " << i;
    }
}

TEST(GroupingStage, NotesEveryCommandAfterItsGroupIsAssigned) {
    struct NoRecycle {
        void operator()(CoreCommand&) const noexcept {}
    };
    struct RouteLog {
        std::vector<std::string>* seen;
        GroupFollower* follow;
        void operator()(std::int64_t sequence, const CoreCommand& cmd) const noexcept {
            seen->push_back(std::to_string(sequence) + ":" + std::to_string(cmd.symbol) + "/"
                            + std::to_string((*follow)(cmd)));
        }
    };

    std::vector<std::string> seen;
    GroupFollower follow;
    TestRing ring{64};
    GroupingProcessor<NoRecycle, RouteLog> stage{
        ring, {}, busy(), {.msgs_in_group_limit = 2}, NoRecycle{}, RouteLog{&seen, &follow}};
    ring.sequencer().add_gating_sequence(stage.sequence());
    for (std::int32_t i = 0; i < 5; ++i) {
        emit(ring, [i](CoreCommand& cmd) {
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.symbol = 10 + i;
        });
    }

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 4; }));
    stage.halt();
    thread.join();

    EXPECT_EQ(seen, (std::vector<std::string>{"0:10/0", "1:11/0", "2:12/1", "3:13/1", "4:14/2"}));
}

TEST(GroupingStage, AThrowingRecycleStopsTheStageAndSaysWhere) {
    struct Throwing {
        void operator()(CoreCommand& cmd) const {
            if (cmd.order_id == 3) {
                throw std::runtime_error{"recycle said no"};
            }
        }
    };

    TestRing ring{64};
    GroupingProcessor<Throwing> stage{ring, {}, busy(), {}, Throwing{}};
    ring.sequencer().add_gating_sequence(stage.sequence());

    for (int i = 0; i < 6; ++i) {
        emit(ring, [i](CoreCommand& cmd) {
            cmd.command = OrderCommandType::NOP;
            cmd.order_id = i;
        });
    }

    std::thread thread{[&] { stage.run(); }};
    thread.join();

    EXPECT_TRUE(stage.failure().failed);
    EXPECT_EQ(stage.failure().sequence, 3);
    EXPECT_EQ(stage.failure().what, "recycle said no");
    EXPECT_EQ(stage.sequence().get(), 3) << "past the failing message, like every other stage";
    EXPECT_FALSE(stage.running());
}

TEST_F(Grouping, TheL2RequestIsCarriedByExactlyOneCommand) {
    Stage stage = make();

    CoreCommand& before = command(OrderCommandType::PLACE_ORDER);
    stage.assign(before);
    EXPECT_EQ(before.service_flags(), 0);

    stage.request_l2_refresh();

    CoreCommand& carrier = command(OrderCommandType::PLACE_ORDER);
    CoreCommand& after = command(OrderCommandType::PLACE_ORDER);
    stage.assign(carrier);
    stage.assign(after);

    EXPECT_EQ(carrier.service_flags(), 1);
    EXPECT_EQ(after.service_flags(), 0) << "the request is consumed, not latched";
}

TEST_F(Grouping, ClosesAPartialGroupWhenItGoesIdle) {
    Stage stage =
        make({.msgs_in_group_limit = 1'000, .max_group_duration = std::chrono::milliseconds{1}});
    ring.sequencer().add_gating_sequence(stage.sequence());

    emit(ring, [](CoreCommand& cmd) { cmd.command = OrderCommandType::PLACE_ORDER; });

    std::thread thread{[&] { stage.run(); }};
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 0; }));
    ASSERT_FALSE(ring[0].group_starts()) << "group 0, as the stage starts";

    // Read through the next command's group: reading the stage's counter would be a data race.
    // Fifty times the deadline, so the wait is not under test.
    std::this_thread::sleep_for(50ms);

    emit(ring, [](CoreCommand& cmd) { cmd.command = OrderCommandType::PLACE_ORDER; });
    ASSERT_TRUE(wait_until([&] { return stage.sequence().get() == 1; }));
    ASSERT_TRUE(ring[1].group_starts())
        << "nothing arrived for fifty milliseconds and the partial group stayed open";
    EXPECT_EQ(ring[1].events_group(), 1);

    stage.halt();
    thread.join();
}

// Master and slave share a thread, so the order recorded is the order that happened.
struct Trace {
    struct Entry {
        char stage;
        std::int64_t sequence;
        std::int64_t group;
    };
    std::vector<Entry> entries;
};

class TwoStep : public ::testing::Test {
protected:
    TestRing ring{1024};
    Trace trace;
    std::int64_t last_group_ = 0;

    void emit_group(std::int64_t group,
                    int count,
                    OrderCommandType type = OrderCommandType::PLACE_ORDER) {
        for (int i = 0; i < count; ++i) {
            emit(ring, [&](CoreCommand& cmd) {
                cmd.command = type;
                if (group != last_group_) {
                    cmd.start_group(group);
                    last_group_ = group;
                }
            });
        }
    }
};

TEST_F(TwoStep, TheSlaveFinishesAGroupBeforeTheMasterOpensTheNext) {
    GroupFollower slave_group;
    GroupFollower master_group_of;
    TwoStepSlaveProcessor slave{ring, {}, [&](std::int64_t sequence, CoreCommand& cmd, bool) {
                                    trace.entries.push_back({'S', sequence, slave_group(cmd)});
                                }};

    TwoStepMasterProcessor master{
        ring, {}, busy(), slave, [&](std::int64_t sequence, CoreCommand& cmd, bool) {
            trace.entries.push_back({'M', sequence, master_group_of(cmd)});
            return false;
        }};

    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    emit_group(0, 4);
    emit_group(1, 3);
    emit_group(2, 5);

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 11; }));
    master.halt();
    thread.join();
    slave.stop();

    ASSERT_EQ(trace.entries.size(), 19U);

    std::int64_t master_group = -1;
    std::size_t slave_entries = 0;
    for (const Trace::Entry& entry : trace.entries) {
        if (entry.stage == 'M') {
            master_group = entry.group;
        } else {
            ++slave_entries;
            EXPECT_EQ(entry.group, master_group)
                << "settlement for group " << entry.group << " ran while the master was in group "
                << master_group << ", at sequence " << entry.sequence;
        }
    }
    EXPECT_EQ(slave_entries, 7U);
}

TEST_F(TwoStep, TheSlaveIsToldWhereEachGroupEnds) {
    std::vector<std::int64_t> ends;
    TwoStepSlaveProcessor slave{ring, {}, [&](std::int64_t sequence, CoreCommand&, bool end) {
                                    if (end) {
                                        ends.push_back(sequence);
                                    }
                                }};
    ring.sequencer().add_gating_sequence(slave.sequence());

    emit_group(0, 4);
    emit_group(1, 3);
    emit_group(2, 5);

    slave.start();
    slave.handling_cycle(4);
    slave.handling_cycle(7);
    slave.handling_cycle(12);
    slave.stop();

    EXPECT_EQ(ends, (std::vector<std::int64_t>{3, 6, 11}));
    EXPECT_EQ(slave.sequence().get(), 11);
}

TEST_F(TwoStep, AThrowingSlaveStopsAndSaysWhere) {
    TwoStepSlaveProcessor slave{ring, {}, [](std::int64_t sequence, CoreCommand&, bool) {
                                    if (sequence == 3) {
                                        throw std::runtime_error{"settlement said no"};
                                    }
                                }};
    ring.sequencer().add_gating_sequence(slave.sequence());

    emit_group(0, 6);

    slave.start();
    slave.handling_cycle(6);
    slave.stop();

    EXPECT_TRUE(slave.failure().failed);
    EXPECT_EQ(slave.failure().sequence, 3);
    EXPECT_EQ(slave.failure().what, "settlement said no");
    EXPECT_EQ(slave.sequence().get(), 3);
}

TEST_F(TwoStep, AHandlerThatLooksAheadIsShownTheCommandsToCome) {
    std::vector<std::string> seen;
    struct LookingAhead {
        std::vector<std::string>* seen;
        bool operator()(std::int64_t, CoreCommand& cmd, bool) const {
            seen->push_back("H" + std::to_string(cmd.order_id));
            return false;
        }
        void prefetch_far(const CoreCommand& cmd) const {
            seen->push_back("F" + std::to_string(cmd.order_id));
        }
        void prefetch_near(const CoreCommand& cmd) const {
            seen->push_back("N" + std::to_string(cmd.order_id));
        }
    };

    TwoStepSlaveProcessor slave{ring, {}, [](std::int64_t, CoreCommand&, bool) {}};
    TwoStepMasterProcessor master{ring, {}, busy(), slave, LookingAhead{&seen}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    for (std::int64_t i = 0; i < 10; ++i) {
        emit(ring, [i](CoreCommand& cmd) { cmd.order_id = 100 + i; });
    }

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 9; }));
    master.halt();
    thread.join();
    slave.stop();

    std::vector<std::string> expected;
    for (std::int64_t at = 0; at < 10; ++at) {
        if (at + 4 <= 9) {
            expected.push_back("F" + std::to_string(100 + at + 4));
        }
        if (at + 2 <= 9) {
            expected.push_back("N" + std::to_string(100 + at + 2));
        }
        expected.push_back("H" + std::to_string(100 + at));
    }
    EXPECT_EQ(seen, expected);
}

TEST_F(TwoStep, TheSlaveNeverOvertakesTheMaster) {
    std::atomic<std::int64_t> master_at{Sequence::kInitial};

    TwoStepSlaveProcessor slave{
        ring, {}, [&](std::int64_t sequence, CoreCommand&, bool) {
            EXPECT_LT(sequence, master_at.load(std::memory_order_acquire) + 1)
                << "the slave read a command the master had not handled";
        }};

    TwoStepMasterProcessor master{
        ring, {}, busy(), slave, [&](std::int64_t sequence, CoreCommand&, bool) {
            master_at.store(sequence, std::memory_order_release);
            return false;
        }};

    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    for (std::int64_t group = 0; group < 6; ++group) {
        emit_group(group, 4);
    }

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 23; }));
    master.halt();
    thread.join();
    slave.stop();
}

TEST_F(TwoStep, ForcePublishReleasesTheSequenceMidBatch) {
    TwoStepSlaveProcessor slave{ring, {}, [](std::int64_t, CoreCommand&, bool) {}};

    std::vector<std::int64_t> published_at;
    const Sequence* master_sequence = nullptr;
    TwoStepMasterProcessor master{
        ring, {}, busy(), slave, [&](std::int64_t sequence, CoreCommand&, bool) {
            published_at.push_back(master_sequence->get());
            return sequence == 2;
        }};
    master_sequence = &master.sequence();

    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());
    emit_group(0, 6);

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 5; }));
    master.halt();
    thread.join();
    slave.stop();

    ASSERT_EQ(published_at.size(), 6U);
    EXPECT_EQ(published_at[3], 2) << "the forced publish was visible to the next command";
    EXPECT_EQ(published_at[0], Sequence::kInitial);
}

TEST_F(TwoStep, ALongGroupIsReleasedEverySixteenCommands) {
    TwoStepSlaveProcessor slave{ring, {}, [](std::int64_t, CoreCommand&, bool) {}};

    std::vector<std::int64_t> published_at;
    const Sequence* master_sequence = nullptr;
    TwoStepMasterProcessor master{ring, {}, busy(), slave, [&](std::int64_t, CoreCommand&, bool) {
                                      published_at.push_back(master_sequence->get());
                                      return false;
                                  }};
    master_sequence = &master.sequence();

    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());
    emit_group(0, 200);

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 199; }));
    master.halt();
    thread.join();
    slave.stop();

    ASSERT_EQ(published_at.size(), 200U);
    EXPECT_EQ(published_at[15], Sequence::kInitial) << "nothing released before sixteen";
    EXPECT_EQ(published_at[16], 15) << "the first sixteen released together";
    EXPECT_EQ(published_at[31], 15) << "and not one at a time after them";
    EXPECT_EQ(published_at[32], 31);
    EXPECT_EQ(published_at[127], 111);
    EXPECT_EQ(published_at[128], 127);
    EXPECT_EQ(published_at[199], 191);
}

struct AnsweringAhead {
    static constexpr std::int64_t kBarrier = 1;
    static constexpr std::int64_t kRefused = 2;

    Trace* trace;
    GroupFollower group{};

    [[nodiscard]] bool ahead() const noexcept { return true; }
    [[nodiscard]] bool settled_first(const CoreCommand& cmd) const noexcept {
        return cmd.order_id == kBarrier;
    }
    [[nodiscard]] bool decide_again(const CoreCommand& cmd) const noexcept {
        return cmd.result_code == CommandResultCode::RISK_NSF;
    }
    bool again(std::int64_t sequence, CoreCommand& cmd) {
        trace->entries.push_back({'A', sequence, group.group});
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        return false;
    }
    bool operator()(std::int64_t sequence, CoreCommand& cmd, bool) {
        trace->entries.push_back({'M', sequence, group(cmd)});
        cmd.result_code = cmd.order_id == kRefused ? CommandResultCode::RISK_NSF
                                                   : CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        return false;
    }
};

class TwoStepAhead : public TwoStep {
protected:
    std::vector<std::int64_t> starts_;
    std::int64_t emitted_ = 0;

    void emit_group_with(std::int64_t group, std::vector<std::int64_t> orders) {
        starts_.push_back(emitted_);
        for (const std::int64_t order : orders) {
            emit(ring, [&](CoreCommand& cmd) {
                cmd.command = OrderCommandType::PLACE_ORDER;
                cmd.order_id = order;
                if (group != last_group_) {
                    cmd.start_group(group);
                    last_group_ = group;
                }
            });
            ++emitted_;
        }
    }

    [[nodiscard]] std::int64_t settled_before(std::size_t index) const {
        return std::count_if(trace.entries.begin(),
                             trace.entries.begin() + static_cast<std::ptrdiff_t>(index),
                             [](const Trace::Entry& entry) { return entry.stage == 'S'; });
    }
};

TEST_F(TwoStepAhead, TheSlaveNeverSettlesTheGroupTheMasterIsIn) {
    Sequence matching;
    GroupFollower slave_group;
    TwoStepSlaveProcessor slave{
        ring, {&matching}, [&](std::int64_t sequence, CoreCommand& cmd, bool) {
            trace.entries.push_back({'S', sequence, slave_group(cmd)});
        }};
    TwoStepMasterProcessor master{ring, {}, busy(), slave, AnsweringAhead{&trace}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    emit_group_with(0, {0, 0, 0, 0});
    emit_group_with(1, {0, 0, 0});
    emit_group_with(2, {0, 0, 0, 0, 0});

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 11; }));
    matching.set(11);
    ASSERT_TRUE(wait_until([&] { return slave.sequence().get() == 6; }))
        << "the groups behind the master's were not settled while it waited";

    emit_group_with(3, {0, 0});
    matching.set(13);
    ASSERT_TRUE(wait_until([&] { return slave.sequence().get() == 11; }));
    master.halt();
    thread.join();
    slave.stop();

    std::map<std::int64_t, std::size_t> last_master_entry;
    for (std::size_t i = 0; i < trace.entries.size(); ++i) {
        if (trace.entries[i].stage == 'M') {
            last_master_entry[trace.entries[i].group] = i;
        }
    }
    std::int64_t expected = 0;
    for (std::size_t i = 0; i < trace.entries.size(); ++i) {
        const Trace::Entry& entry = trace.entries[i];
        if (entry.stage != 'S') {
            continue;
        }
        EXPECT_EQ(entry.sequence, expected++) << "settled out of order";
        EXPECT_GT(i, last_master_entry.at(entry.group))
            << "sequence " << entry.sequence << " of group " << entry.group
            << " was settled before the master had finished its group";
        EXPECT_LT(entry.group, 3) << "the group the master is in was settled";
    }
    EXPECT_EQ(expected, 12);
}

TEST_F(TwoStepAhead, ARefusalIsAskedAgainOnceEveryGroupBeforeItIsSettled) {
    TwoStepSlaveProcessor slave{ring, {}, [&](std::int64_t sequence, CoreCommand&, bool) {
                                    trace.entries.push_back({'S', sequence, 0});
                                }};
    TwoStepMasterProcessor master{ring, {}, busy(), slave, AnsweringAhead{&trace}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    using H = AnsweringAhead;
    emit_group_with(0, {0, 0, 0, 0});
    emit_group_with(1, {0, H::kRefused, 0});
    emit_group_with(2, {0, H::kBarrier, 0, 0, 0});
    emit_group_with(3, {H::kRefused, 0});

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 13; }));
    master.halt();
    thread.join();
    slave.stop();

    std::vector<std::int64_t> asked_again;
    for (std::size_t i = 0; i < trace.entries.size(); ++i) {
        const Trace::Entry& entry = trace.entries[i];
        const std::int64_t group_start =
            *std::prev(std::upper_bound(starts_.begin(), starts_.end(), entry.sequence));
        if (entry.stage == 'A') {
            asked_again.push_back(entry.sequence);
            EXPECT_EQ(settled_before(i), group_start)
                << "sequence " << entry.sequence
                << " was asked again with other than the groups before it settled";
        }
        if (entry.stage == 'M' && entry.sequence == 8) {
            EXPECT_EQ(settled_before(i), group_start)
                << "the barrier was asked before the groups before it were settled";
        }
    }
    EXPECT_EQ(asked_again, (std::vector<std::int64_t>{5, 12}));
    for (const Trace::Entry& entry : trace.entries) {
        EXPECT_FALSE(entry.stage == 'S' && entry.sequence >= 12)
            << "the master's own group was settled";
    }
}

TEST_F(TwoStepAhead, AMasterThatDoesNotRunAheadSettlesAtTheNextGroup) {
    struct NotAhead : AnsweringAhead {
        [[nodiscard]] bool ahead() const noexcept { return false; }
    };
    TwoStepSlaveProcessor slave{ring, {}, [&](std::int64_t sequence, CoreCommand&, bool) {
                                    trace.entries.push_back({'S', sequence, 0});
                                }};
    TwoStepMasterProcessor master{ring, {}, busy(), slave, NotAhead{{&trace}}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    using H = AnsweringAhead;
    emit_group_with(0, {0, 0, 0});
    emit_group_with(1, {0, H::kRefused, 0});

    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 5; }));
    std::this_thread::sleep_for(2ms);
    master.halt();
    thread.join();
    slave.stop();

    std::string order;
    for (const Trace::Entry& entry : trace.entries) {
        order += entry.stage;
    }
    EXPECT_EQ(order, "MMMSSSMMM");
}

TEST_F(TwoStep, AMasterThatPicksIsHandedOnlyItsCommandsAndKeepsTheGroups) {
    std::vector<std::uint8_t> notes(1024, 0);
    struct Picking {
        const std::vector<std::uint8_t>* notes;
        std::vector<std::int64_t>* handled;
        std::vector<std::int64_t>* looked;
        const std::vector<std::int64_t>* settled;
        std::map<std::int64_t, std::size_t>* settled_when;
        [[nodiscard]] bool picks() const noexcept { return true; }
        [[nodiscard]] std::uint8_t note(std::int64_t sequence) const noexcept {
            return (*notes)[static_cast<std::size_t>(sequence)];
        }
        [[nodiscard]] bool passes(std::uint8_t note) const noexcept { return (note & 0x7F) != 1; }
        bool operator()(std::int64_t sequence, CoreCommand&, bool) const {
            handled->push_back(sequence);
            (*settled_when)[sequence] = settled->size();
            return false;
        }
        void prefetch_far(const CoreCommand& cmd) const { looked->push_back(cmd.order_id); }
        void prefetch_near(const CoreCommand& cmd) const { looked->push_back(cmd.order_id); }
    };
    std::vector<std::int64_t> handled;
    std::vector<std::int64_t> looked;
    std::vector<std::int64_t> settled;
    std::map<std::int64_t, std::size_t> settled_when;
    TwoStepSlaveProcessor slave{
        ring, {}, [&](std::int64_t sequence, CoreCommand&, bool) { settled.push_back(sequence); }};
    TwoStepMasterProcessor master{
        ring, {}, busy(), slave, Picking{&notes, &handled, &looked, &settled, &settled_when}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    for (std::int64_t i = 0; i < 30; ++i) {
        notes[static_cast<std::size_t>(i)] = i % 3 == 0 ? 1 : 0;
        if (i == 10 || i == 21) {
            notes[static_cast<std::size_t>(i)] |= 0x80;
        }
        emit(ring, [i](CoreCommand& cmd) {
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.order_id = i;
        });
    }
    slave.start();
    std::thread thread{[&] { master.run(); }};
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 29; }));
    master.halt();
    thread.join();
    slave.stop();

    std::vector<std::int64_t> mine;
    for (std::int64_t i = 0; i < 30; i += 3) {
        mine.push_back(i);
    }
    EXPECT_EQ(handled, mine);
    for (const std::int64_t id : looked) {
        EXPECT_EQ(id % 3, 0) << "looked at command " << id << ", which is not this shard's";
    }
    EXPECT_EQ(settled_when[9], 0U);
    EXPECT_EQ(settled_when[12], 10U);
    EXPECT_EQ(settled_when[18], 10U);
    EXPECT_EQ(settled_when[21], 21U);
    std::vector<std::int64_t> expected_settled;
    for (std::int64_t i = 0; i <= 20; ++i) {
        expected_settled.push_back(i);
    }
    EXPECT_EQ(settled, expected_settled);
}

TEST_F(TwoStep, APickingMasterKeepsItsCommandsAndGroupsOverManyWindowsAndLaps) {
    constexpr std::int64_t kCommands = 5000;
    constexpr std::int64_t kGroup = 300;
    const auto mine = [](std::int64_t i) { return i % 5 == 0 || i % 37 == 0; };
    std::vector<std::uint8_t> notes(1024, 0);
    std::atomic<std::int64_t> selects{0};
    struct Selecting {
        const std::vector<std::uint8_t>* notes;
        std::vector<std::int64_t>* handled;
        std::vector<std::int64_t>* looked;
        std::atomic<std::int64_t>* selects;
        [[nodiscard]] bool picks() const noexcept { return true; }
        [[nodiscard]] std::uint8_t note(std::int64_t sequence) const noexcept {
            return (*notes)[static_cast<std::size_t>(sequence) & 1023];
        }
        [[nodiscard]] bool passes(std::uint8_t note) const noexcept {
            const auto who = static_cast<std::uint8_t>(note & 0x7F);
            return who != 0x7F && who != 1;
        }
        std::size_t select(std::int64_t from,
                           std::int64_t to,
                           std::span<std::int64_t> out) const noexcept {
            selects->fetch_add(1, std::memory_order_relaxed);
            EXPECT_LE(to - from + 1, static_cast<std::int64_t>(out.size()));
            std::size_t count = 0;
            for (std::int64_t sequence = from; sequence <= to; ++sequence) {
                const std::uint8_t at = note(sequence);
                if ((at & 0x80) != 0 || !passes(at)) {
                    out[count++] = sequence;
                }
            }
            return count;
        }
        bool operator()(std::int64_t sequence, CoreCommand& cmd, bool) const {
            EXPECT_EQ(cmd.order_id, sequence);
            handled->push_back(sequence);
            return false;
        }
        void prefetch_far(const CoreCommand& cmd) const { looked->push_back(cmd.order_id); }
        void prefetch_near(const CoreCommand& cmd) const { looked->push_back(cmd.order_id); }
    };
    std::vector<std::int64_t> handled;
    std::vector<std::int64_t> looked;
    std::vector<std::int64_t> settled;
    TwoStepSlaveProcessor slave{
        ring, {}, [&](std::int64_t sequence, CoreCommand&, bool) { settled.push_back(sequence); }};
    TwoStepMasterProcessor master{
        ring, {}, busy(), slave, Selecting{&notes, &handled, &looked, &selects}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    slave.start();
    std::thread thread{[&] { master.run(); }};
    for (std::int64_t i = 0; i < kCommands; ++i) {
        std::uint8_t note = mine(i) ? (i % 37 == 0 ? 0x7F : 1) : (i % 2 == 0 ? 0x7E : 0);
        if (i % kGroup == 1) {
            note = static_cast<std::uint8_t>(note | 0x80);
        }
        // Written before the slot is published, as the grouping stage does.
        const std::int64_t at = ring.sequencer().next(1);
        notes[static_cast<std::size_t>(at) & 1023] = note;
        ring[at].order_id = at;
        ring[at].command = OrderCommandType::PLACE_ORDER;
        ring.sequencer().publish(at, at);
    }
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == kCommands - 1; }));
    master.halt();
    thread.join();
    slave.stop();

    std::vector<std::int64_t> expected;
    for (std::int64_t i = 0; i < kCommands; ++i) {
        if (mine(i)) {
            expected.push_back(i);
        }
    }
    EXPECT_EQ(handled, expected);
    EXPECT_GT(selects.load(), kCommands / 64);
    for (const std::int64_t id : looked) {
        ASSERT_TRUE(mine(id)) << "looked at command " << id << ", which is not this shard's";
    }
    const std::int64_t last_start = ((kCommands - 2) / kGroup) * kGroup + 1;
    ASSERT_EQ(static_cast<std::int64_t>(settled.size()), last_start);
    for (std::int64_t i = 0; i < last_start; ++i) {
        ASSERT_EQ(settled[static_cast<std::size_t>(i)], i);
    }
}

TEST_F(TwoStep, APickingMasterReleasesWhatItHasPassedWithinABatch) {
    std::vector<std::uint8_t> notes(1024, 0);
    std::atomic<bool> go{false};
    struct Blocking {
        const std::vector<std::uint8_t>* notes;
        std::atomic<bool>* go;
        [[nodiscard]] bool picks() const noexcept { return true; }
        [[nodiscard]] std::uint8_t note(std::int64_t sequence) const noexcept {
            return (*notes)[static_cast<std::size_t>(sequence)];
        }
        [[nodiscard]] bool passes(std::uint8_t note) const noexcept { return (note & 0x7F) != 1; }
        bool operator()(std::int64_t sequence, CoreCommand&, bool) const {
            while (sequence == 42 && !go->load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            return false;
        }
    };
    TwoStepSlaveProcessor slave{ring, {}, [](std::int64_t, CoreCommand&, bool) {}};
    TwoStepMasterProcessor master{ring, {}, busy(), slave, Blocking{&notes, &go}};
    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());
    for (std::int64_t i = 0; i < 60; ++i) {
        notes[static_cast<std::size_t>(i)] = i % 3 == 0 ? 1 : 0;
        emit(ring, [](CoreCommand& cmd) { cmd.command = OrderCommandType::PLACE_ORDER; });
    }
    slave.start();
    std::thread thread{[&] { master.run(); }};
    const bool released = wait_until([&] { return master.sequence().get() >= 31; });
    go.store(true, std::memory_order_release);
    ASSERT_TRUE(wait_until([&] { return master.sequence().get() == 59; }));
    master.halt();
    thread.join();
    slave.stop();
    EXPECT_TRUE(released) << "nothing released before the batch ended";
}

TEST_F(TwoStep, ShutdownDrainsTheSlaveAndStopsTheMaster) {
    std::vector<std::int64_t> slave_saw;
    TwoStepSlaveProcessor slave{ring, {}, [&](std::int64_t sequence, CoreCommand&, bool) {
                                    slave_saw.push_back(sequence);
                                }};

    std::vector<std::int64_t> master_saw;
    TwoStepMasterProcessor master{
        ring, {}, busy(), slave, [&](std::int64_t sequence, CoreCommand&, bool) {
            master_saw.push_back(sequence);
            return false;
        }};

    ring.sequencer().add_gating_sequence(slave.sequence());
    ring.sequencer().add_gating_sequence(master.sequence());

    emit_group(0, 3);
    emit(ring, [](CoreCommand& cmd) { cmd.command = OrderCommandType::SHUTDOWN_SIGNAL; });
    emit_group(0, 2);

    slave.start();
    std::thread thread{[&] { master.run(); }};
    thread.join();
    slave.stop();

    EXPECT_EQ(master_saw, (std::vector<std::int64_t>{0, 1, 2, 3}));
    EXPECT_EQ(slave_saw, (std::vector<std::int64_t>{0, 1, 2, 3}))
        << "the shutdown itself is drained too, so nothing is left half-settled";
    EXPECT_EQ(master.sequence().get(), 3);
}

} // namespace
} // namespace oeme::core
