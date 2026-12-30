// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/core_counters.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>

namespace oeme::core {
namespace {

TEST(AnswerCounts, EachTypeAndResultHasACellOfItsOwn) {
    AnswerCounts counts;
    counts.count(OrderCommandType::PLACE_ORDER, CommandResultCode::SUCCESS);
    counts.count(OrderCommandType::PLACE_ORDER, CommandResultCode::SUCCESS);
    counts.count(OrderCommandType::PLACE_ORDER, CommandResultCode::RISK_NSF);
    counts.count(OrderCommandType::CANCEL_ORDER, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    const std::size_t place = AnswerCounts::command_index(OrderCommandType::PLACE_ORDER);
    const std::size_t cancel = AnswerCounts::command_index(OrderCommandType::CANCEL_ORDER);
    EXPECT_EQ(counts.at(place, AnswerCounts::result_index(CommandResultCode::SUCCESS)), 2U);
    EXPECT_EQ(counts.at(place, AnswerCounts::result_index(CommandResultCode::RISK_NSF)), 1U);
    EXPECT_EQ(
        counts.at(cancel, AnswerCounts::result_index(CommandResultCode::MATCHING_UNKNOWN_ORDER_ID)),
        1U);
    EXPECT_EQ(counts.at(cancel, AnswerCounts::result_index(CommandResultCode::SUCCESS)), 0U);
}

TEST(AnswerCounts, EveryEnumeratorIsFoundUnderItsOwnName) {
    for (const auto& entry : EnumTraits<OrderCommandType>::entries) {
        EXPECT_EQ(AnswerCounts::command_name(AnswerCounts::command_index(entry.value)), entry.name);
    }
    for (const auto& entry : EnumTraits<CommandResultCode>::entries) {
        EXPECT_EQ(AnswerCounts::result_name(AnswerCounts::result_index(entry.value)), entry.name);
    }
}

TEST(AnswerCounts, ACodeNoEnumeratorNamesIsOther) {
    EXPECT_EQ(
        AnswerCounts::command_name(AnswerCounts::command_index(static_cast<OrderCommandType>(77))),
        "OTHER");
    EXPECT_EQ(AnswerCounts::result_name(
                  AnswerCounts::result_index(static_cast<CommandResultCode>(-7777))),
              "OTHER");
    EXPECT_EQ(AnswerCounts::result_name(
                  AnswerCounts::result_index(static_cast<CommandResultCode>(12345))),
              "OTHER");
    EXPECT_EQ(AnswerCounts::result_name(
                  AnswerCounts::result_index(static_cast<CommandResultCode>(-123456))),
              "OTHER");
    AnswerCounts counts;
    counts.count(static_cast<OrderCommandType>(-100), static_cast<CommandResultCode>(-123456));
    EXPECT_EQ(counts.at(AnswerCounts::kCommands - 1, AnswerCounts::kResults - 1), 1U);
}

TEST(AnswerLatency, StampsOnlyTheSampledSequencesOfARun) {
    AnswerLatency latency{1'024, 2}; // one in four
    ASSERT_TRUE(latency.on());
    EXPECT_TRUE(latency.sampled(8));
    EXPECT_FALSE(latency.sampled(9));
    latency.stamp(5, 13, 1'000); // 8 and 12
    latency.stamp(14, 14, 5'000); // none: 14 is not sampled
    latency.answered(8, 1'250);
    latency.answered(12, 1'700);
    EXPECT_EQ(latency.histogram().count(), 2U);
    EXPECT_EQ(latency.histogram().sum(), 250U + 700U);
}

TEST(AnswerLatency, AStampIsTheRunsAndALapLaterItsEntryIsWrittenAgain) {
    AnswerLatency latency{16, 0};
    latency.stamp(0, 15, 100);
    latency.answered(3, 130);
    latency.stamp(16, 31, 1'000); // the next lap: sequence 19 takes 3's entry
    latency.answered(19, 1'010);
    EXPECT_EQ(latency.histogram().sum(), 30U + 10U);
}

TEST(AnswerLatency, ANegativeShiftSamplesNothing) {
    const AnswerLatency latency{1'024, -1};
    EXPECT_FALSE(latency.on());
}

} // namespace
} // namespace oeme::core
