// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/node/stall_watch.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <vector>

namespace oeme::core {
namespace {

using namespace std::chrono_literals;
using Clock = StallWatch::Clock;

PipelinedExchangeCore::StagePositions at(std::int64_t claimed) {
    PipelinedExchangeCore::StagePositions p;
    p.claimed = claimed;
    p.grouping = claimed;
    p.journal = claimed;
    p.durable = claimed;
    p.replicated = claimed;
    p.results = claimed;
    p.risk = {claimed};
    p.settle = {claimed};
    p.matching = {claimed, claimed};
    return p;
}

TEST(StallWatch, TheStagesComeInThePipelinesOrder) {
    std::vector<std::string> names;
    for (const StageMark& stage : primary_stages(at(5))) {
        names.push_back(stage.name);
    }
    EXPECT_EQ(names,
              (std::vector<std::string>{"grouping", "journal", "durable", "risk 0", "matching 0",
                                        "matching 1", "settle 0", "replicated", "results"}));
    PipelinedExchangeCore::StagePositions unjournaled = at(5);
    unjournaled.journal = -2;
    unjournaled.durable = -2;
    unjournaled.replicated = -2;
    EXPECT_EQ(primary_stages(unjournaled).size(), 6U) << "no journal and no standby: not stages";
}

TEST(StallWatch, AnIdleCoreHasNothingStalledHoweverLong) {
    StallWatch watch;
    const auto t0 = Clock::now();
    EXPECT_EQ(watch.observe(primary_stages(at(7)), t0, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(at(7)), t0 + 1h, 1s), "");
}

TEST(StallWatch, AnIdleCoresR2BehindByTheOpenGroupIsNotAStall) {
    std::vector<std::string> lagging;
    for (const StageMark& stage : primary_stages(at(5))) {
        if (stage.lags_while_idle) {
            lagging.push_back(stage.name);
        }
    }
    EXPECT_EQ(lagging, std::vector<std::string>{"settle 0"});
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.settle = {97};
    EXPECT_EQ(watch.observe(primary_stages(p), t0, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1h, 1s), "")
        << "an idle core's R2 was held against it";
    EXPECT_EQ(stage_behind(primary_stages(p)), "settle 0") << "a stop that did not drain says so";
}

TEST(StallWatch, AnR2ThatStopsIsFoundAsItsR1OnceR1HoldsWork) {
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.settle = {97};
    EXPECT_EQ(watch.observe(primary_stages(p), t0, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 10s, 1s), "") << "idle";
    p.claimed = 101;
    p.grouping = 101;
    p.journal = 101;
    p.durable = 101;
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 10s, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 10s + 500ms, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 11s, 1s), "risk 0");
}

TEST(StallWatch, NamesTheFirstStageThatHoldsWorkPastTheBound) {
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.durable = 40;
    p.replicated = 40;
    p.results = 40;
    EXPECT_EQ(watch.observe(primary_stages(p), t0, 2s), "") << "not yet past the bound";
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1s, 2s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 2s, 2s), "durable");
    EXPECT_EQ(stage_behind(primary_stages(p)), "durable");
}

TEST(StallWatch, AStageThatMovesIsNotStalled) {
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.results = 10;
    static_cast<void>(watch.observe(primary_stages(p), t0, 2s));
    p.results = 11;
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 3s, 2s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 4s, 2s), "")
        << "the clock restarted at the move";
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 5s, 2s), "results");
}

TEST(StallWatch, WaitingOnTheStandbyIsNotAStall) {
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.replicated = 50;
    p.results = 50;
    static_cast<void>(watch.observe(primary_stages(p), t0, 1s));
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1min, 1s), "")
        << "the stage after it waits on it, so it is not named either";
    EXPECT_EQ(stage_behind(primary_stages(p)), "replicated") << "a stop still says where it was";
}

TEST(StallWatch, AnEarlierStageStalledWinsOverAPeerWait) {
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.matching = {100, 60};
    p.settle = {60};
    p.replicated = 60;
    p.results = 60;
    static_cast<void>(watch.observe(primary_stages(p), t0, 1s));
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 2s, 1s), "matching 1");
}

TEST(StallWatch, AStageShortOfWhereAPeerWaitStoppedIsJudged) {
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.replicated = 90;
    p.results = 80;
    EXPECT_EQ(watch.observe(primary_stages(p), t0, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 999ms, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1s, 1s), "results")
        << "a stage short of the peer wait's position was taken for waiting on the peer";
    p.results = 90;
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1min, 1s), "");
}

TEST(StallWatch, AJournalHeldByItsStandbyIsNotAStallNorAreTheStagesBehindIt) {
    std::vector<std::string> peer;
    PipelinedExchangeCore::StagePositions p = at(100);
    p.held_by_standby = true;
    for (const StageMark& stage : primary_stages(p)) {
        if (stage.waits_on_peer) {
            peer.push_back(stage.name);
        }
    }
    EXPECT_EQ(peer, (std::vector<std::string>{"grouping", "journal", "durable", "replicated"}));
    peer.clear();
    p.held_by_standby = false;
    for (const StageMark& stage : primary_stages(p)) {
        if (stage.waits_on_peer) {
            peer.push_back(stage.name);
        }
    }
    EXPECT_EQ(peer, std::vector<std::string>{"replicated"}) << "not held, the journal is its own";

    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions held = at(100);
    held.held_by_standby = true;
    held.grouping = 80;
    held.journal = 60;
    held.durable = 60;
    held.risk = {80};
    held.matching = {80, 80};
    held.settle = {80};
    held.replicated = 60;
    held.results = 60;
    {
        StallWatch watch;
        EXPECT_EQ(watch.observe(primary_stages(held), t0, 1s), "");
        EXPECT_EQ(watch.observe(primary_stages(held), t0 + 1min, 1s), "")
            << "a journal its standby holds back was held against the primary";
        EXPECT_EQ(stage_behind(primary_stages(held)), "grouping") << "a stop still says where";
    }
    {
        PipelinedExchangeCore::StagePositions own = held;
        own.held_by_standby = false;
        StallWatch watch;
        EXPECT_EQ(watch.observe(primary_stages(own), t0, 1s), "");
        EXPECT_EQ(watch.observe(primary_stages(own), t0 + 999ms, 1s), "");
        EXPECT_EQ(watch.observe(primary_stages(own), t0 + 1s, 1s), "grouping");
    }
}

TEST(StallWatch, AStageBehindAPeerWaitIsGivenTheWholeBoundOnceTheWaitEnds) {
    // `replicated` moves a moment before `results`: a look between must not call `results` stalled.
    StallWatch watch;
    const auto t0 = Clock::now();
    PipelinedExchangeCore::StagePositions p = at(100);
    p.replicated = 50;
    p.results = 50;
    EXPECT_EQ(watch.observe(primary_stages(p), t0, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1min, 1s), "");
    p.replicated = 100;
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1min + 1ms, 1s), "")
        << "a stage behind the standby's wait was judged by the clock of before the wait";
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1min + 999ms, 1s), "");
    EXPECT_EQ(watch.observe(primary_stages(p), t0 + 1min + 1s, 1s), "results")
        << "the wait over, a stage that does not move is the primary's";

    StallWatch journal_watch;
    PipelinedExchangeCore::StagePositions h = at(100);
    h.held_by_standby = true;
    h.grouping = 70;
    h.journal = 60;
    h.durable = 60;
    h.risk = {70};
    h.matching = {70, 70};
    h.settle = {70};
    h.replicated = 60;
    h.results = 60;
    EXPECT_EQ(journal_watch.observe(primary_stages(h), t0, 1s), "");
    EXPECT_EQ(journal_watch.observe(primary_stages(h), t0 + 1min, 1s), "");
    h.held_by_standby = false;
    EXPECT_EQ(journal_watch.observe(primary_stages(h), t0 + 1min + 1ms, 1s), "")
        << "a journal whose hold just ended was taken for stalled";
    EXPECT_EQ(journal_watch.observe(primary_stages(h), t0 + 1min + 1s, 1s), "grouping");
}

} // namespace
} // namespace oeme::core
