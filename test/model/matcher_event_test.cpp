// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/matcher_event.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <string_view>

namespace oeme::core {
namespace {

constexpr MatcherTradeEvent trade() noexcept {
    return MatcherTradeEvent{
        .price = 15'400,
        .size = 5,
        .bidder_hold_price = 15'800,
        .matched_order_id = 7'001,
        .matched_order_uid = 1'001,
        .trade_id = 1,
        .section = 0,
        .next = kNoEvent,
        .event_type = MatcherEventType::TRADE,
        .active_order_completed = false,
        .matched_order_completed = true,
    };
}

constexpr MatcherTradeEvent reject() noexcept {
    return MatcherTradeEvent{
        .price = 15'400,
        .size = 7,
        .bidder_hold_price = 15'800,
        .matched_order_id = 0,
        .matched_order_uid = 0,
        .section = 0,
        .next = kNoEvent,
        .event_type = MatcherEventType::REJECT,
        .active_order_completed = true,
        .matched_order_completed = false,
        .reason = RejectReason::UNFILLED,
    };
}

TEST(MatcherEventLayout, FitsInACacheLine) {
    EXPECT_EQ(sizeof(MatcherTradeEvent), 64U);
    EXPECT_EQ(alignof(MatcherTradeEvent), 8U);
    EXPECT_LE(sizeof(MatcherTradeEvent), 64U);
}

TEST(MatcherEvent, DefaultsToAnUnlinkedNode) {
    const MatcherTradeEvent event{};
    EXPECT_EQ(event.next, kNoEvent);
    EXPECT_NE(kNoEvent, 0U) << "zero must not mean 'no event': index 0 is a real pool slot";
}

TEST(MatcherEventValidation, AcceptsAWellFormedTradeAndReject) {
    EXPECT_TRUE(trade().validate_internal_state());
    EXPECT_TRUE(reject().validate_internal_state());
}

TEST(MatcherEventValidation, RejectionAlwaysEndsTheTaker) {
    MatcherTradeEvent event = reject();
    event.active_order_completed = false;
    EXPECT_FALSE(event.validate_internal_state());
}

TEST(MatcherEventValidation, RejectionHasNoMaker) {
    MatcherTradeEvent with_maker = reject();
    with_maker.matched_order_id = 7'001;
    EXPECT_FALSE(with_maker.validate_internal_state());

    MatcherTradeEvent completed_maker = reject();
    completed_maker.matched_order_completed = true;
    EXPECT_FALSE(completed_maker.validate_internal_state());
}

TEST(MatcherEventValidation, ARejectionSaysWhyAndNothingElseDoes) {
    MatcherTradeEvent silent = reject();
    silent.reason = RejectReason::NONE;
    EXPECT_FALSE(silent.validate_internal_state());

    MatcherTradeEvent reasoned_trade = trade();
    reasoned_trade.reason = RejectReason::UNFILLED;
    EXPECT_FALSE(reasoned_trade.validate_internal_state());
}

TEST(MatcherEventValidation, ATradeHasANumberAndNothingElseDoes) {
    MatcherTradeEvent unnumbered = trade();
    unnumbered.trade_id = 0;
    EXPECT_FALSE(unnumbered.validate_internal_state());

    MatcherTradeEvent numbered_reject = reject();
    numbered_reject.trade_id = 3;
    EXPECT_FALSE(numbered_reject.validate_internal_state());
}

TEST(MatcherEventValidation, ReduceHasNoMakerEither) {
    MatcherTradeEvent reduce{};
    reduce.event_type = MatcherEventType::REDUCE;
    reduce.price = 15'400;
    reduce.size = 3;
    EXPECT_TRUE(reduce.validate_internal_state());

    reduce.matched_order_id = 7'001;
    EXPECT_FALSE(reduce.validate_internal_state());
}

TEST(MatcherEventValidation, RejectsANegativeSize) {
    MatcherTradeEvent event = trade();
    event.size = -1;
    EXPECT_FALSE(event.validate_internal_state());
}

TEST(MatcherEventValidation, ATradeMayLeaveTheTakerAlive) {
    MatcherTradeEvent event = trade();
    EXPECT_FALSE(event.active_order_completed);
    EXPECT_TRUE(event.validate_internal_state());
}

TEST(MatcherEvent, RejectionCarriesTheTakersPrice) {
    EXPECT_NE(reject().price, 0);
    EXPECT_EQ(reject().price, 15'400);
}

struct FieldMutation {
    std::string_view name;
    void (*apply)(MatcherTradeEvent&);
};

constexpr FieldMutation kMutations[] = {
    {"price", [](MatcherTradeEvent& e) { e.price += 1; }},
    {"size", [](MatcherTradeEvent& e) { e.size += 1; }},
    {"bidder_hold_price", [](MatcherTradeEvent& e) { e.bidder_hold_price += 1; }},
    {"matched_order_id", [](MatcherTradeEvent& e) { e.matched_order_id += 1; }},
    {"matched_order_uid", [](MatcherTradeEvent& e) { e.matched_order_uid += 1; }},
    {"section", [](MatcherTradeEvent& e) { e.section += 1; }},
    {"event_type", [](MatcherTradeEvent& e) { e.event_type = MatcherEventType::REDUCE; }},
    {"active_order_completed",
     [](MatcherTradeEvent& e) { e.active_order_completed = !e.active_order_completed; }},
    {"matched_order_completed",
     [](MatcherTradeEvent& e) { e.matched_order_completed = !e.matched_order_completed; }},
    {"reason", [](MatcherTradeEvent& e) { e.reason = RejectReason::SELF_TRADE; }},
    {"trade_id", [](MatcherTradeEvent& e) { e.trade_id += 1; }},
};

TEST(MatcherEventHash, EveryFieldExceptTheLinkReaches) {
    const StateHash baseline = trade().state_hash();

    for (const auto& mutation : kMutations) {
        SCOPED_TRACE(std::string{mutation.name});
        MatcherTradeEvent mutated = trade();
        mutation.apply(mutated);
        EXPECT_NE(mutated.state_hash(), baseline);
    }
}

TEST(MatcherEventHash, DistinctFieldsProduceDistinctHashes) {
    std::set<StateHash> hashes{trade().state_hash()};

    for (const auto& mutation : kMutations) {
        MatcherTradeEvent mutated = trade();
        mutation.apply(mutated);
        EXPECT_TRUE(hashes.insert(mutated.state_hash()).second)
            << "mutating " << mutation.name << " collided with another mutation";
    }
    EXPECT_EQ(hashes.size(), std::size(kMutations) + 1);
}

TEST(MatcherEventHash, MutationTableCoversEveryHashedField) {
    EXPECT_EQ(std::size(kMutations), 11U);
}

TEST(MatcherEventHash, ExcludesTheChainLink) {
    MatcherTradeEvent head = trade();
    head.next = 17;

    EXPECT_EQ(head.state_hash(), trade().state_hash());
    EXPECT_EQ(head, trade());
}

TEST(MatcherEventHash, DistinguishesTwoFillsAgainstDifferentMakers) {
    MatcherTradeEvent first = trade();
    MatcherTradeEvent second = trade();
    second.matched_order_id = first.matched_order_id + 1;

    EXPECT_NE(first.state_hash(), second.state_hash());
}

TEST(MatcherEventHash, DistinguishesARejectFromATradeOfTheSameShape) {
    MatcherTradeEvent as_trade = reject();
    as_trade.event_type = MatcherEventType::TRADE;
    EXPECT_NE(as_trade.state_hash(), reject().state_hash());
}

TEST(MatcherEventHash, IsAvailableAtCompileTime) {
    static_assert(trade().validate_internal_state());
    static_assert(reject().validate_internal_state());
    static_assert(trade().state_hash() != reject().state_hash());
    SUCCEED();
}

} // namespace
} // namespace oeme::core
