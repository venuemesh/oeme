// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/client_sessions.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/stream_feed.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <vector>

namespace oeme::core {
namespace {

TEST(SessionSequences, ANewNumberIsAdmittedAndAnOldOneIsNot) {
    SessionSequences tables;
    EXPECT_TRUE(tables.admit(7, 1));
    EXPECT_FALSE(tables.admit(7, 1)) << "the same number again";
    EXPECT_TRUE(tables.admit(7, 5));
    EXPECT_FALSE(tables.admit(7, 4)) << "below the highest";
    EXPECT_FALSE(tables.admit(7, 5));
    EXPECT_TRUE(tables.admit(7, 6));
    EXPECT_EQ(tables.highest(7), 6);
}

TEST(SessionSequences, SessionsDoNotShareNumbers) {
    SessionSequences tables;
    EXPECT_TRUE(tables.admit(1, 10));
    EXPECT_TRUE(tables.admit(2, 1));
    EXPECT_TRUE(tables.admit(-3, 1))
        << "a session id may be negative, and is not the map's empty key";
    EXPECT_EQ(tables.highest(1), 10);
    EXPECT_EQ(tables.highest(2), 1);
    EXPECT_EQ(tables.highest(99), 0);
    EXPECT_EQ(tables.size(), 3U);
}

TEST(SessionSequences, ANumberBelowOneIsNoIdentityAndIsAlwaysNew) {
    SessionSequences tables;
    EXPECT_TRUE(tables.admit(7, 0));
    EXPECT_TRUE(tables.admit(7, 0));
    EXPECT_TRUE(tables.admit(7, -4));
    EXPECT_EQ(tables.size(), 0U);
}

TEST(SessionSequences, ASnapshotRebuildsTheTableAndItsHash) {
    SessionSequences tables;
    ASSERT_TRUE(tables.admit(9, 3));
    ASSERT_TRUE(tables.admit(2, 8));
    ASSERT_TRUE(tables.admit(-1, 1));

    BytesWriter out;
    tables.write_snapshot(out);
    SessionSequences back;
    ASSERT_TRUE(back.admit(500, 500)) << "what is there is replaced, not added to";
    BytesReader in{out.bytes()};
    ASSERT_TRUE(back.read_snapshot(in));

    EXPECT_EQ(back.size(), 3U);
    EXPECT_EQ(back.highest(9), 3);
    EXPECT_EQ(back.highest(500), 0);
    EXPECT_EQ(back.state_hash(), tables.state_hash());
    EXPECT_FALSE(back.admit(2, 8));
}

TEST(SessionSequences, EqualTablesAreEqualBytesWhateverTheOrderTheyWereBuiltIn) {
    SessionSequences a;
    SessionSequences b;
    ASSERT_TRUE(a.admit(1, 1));
    ASSERT_TRUE(a.admit(2, 2));
    ASSERT_TRUE(b.admit(2, 2));
    ASSERT_TRUE(b.admit(1, 1));
    BytesWriter x;
    BytesWriter y;
    a.write_snapshot(x);
    b.write_snapshot(y);
    EXPECT_EQ(x.bytes().size(), y.bytes().size());
    EXPECT_TRUE(std::equal(x.bytes().begin(), x.bytes().end(), y.bytes().begin()));
}

TEST(SessionSequences, ADifferentHighestIsADifferentHash) {
    SessionSequences a;
    SessionSequences b;
    ASSERT_TRUE(a.admit(1, 5));
    ASSERT_TRUE(b.admit(1, 6));
    EXPECT_NE(a.state_hash(), b.state_hash());
}

TEST(SessionSequences, ADamagedSnapshotIsRefused) {
    SessionSequences tables;
    ASSERT_TRUE(tables.admit(1, 1));
    BytesWriter out;
    tables.write_snapshot(out);

    {
        std::vector<std::byte> cut(out.bytes().begin(), out.bytes().end() - 3);
        BytesReader in{cut};
        SessionSequences back;
        EXPECT_FALSE(back.read_snapshot(in));
    }
    {
        SessionOutcomes outcomes;
        outcomes.record(1, 1, CommandResultCode::SUCCESS);
        BytesWriter other;
        outcomes.write_snapshot(other);
        BytesReader in{other.bytes()};
        SessionSequences back;
        EXPECT_FALSE(back.read_snapshot(in));
    }
}

TEST(SessionOutcomes, AnOutcomeIsFoundByItsNumber) {
    SessionOutcomes outcomes;
    outcomes.record(4, 1, CommandResultCode::SUCCESS);
    outcomes.record(4, 2, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(outcomes.find(4, 1), CommandResultCode::SUCCESS);
    EXPECT_EQ(outcomes.find(4, 2), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(outcomes.find(4, 3), std::nullopt);
    EXPECT_EQ(outcomes.find(5, 1), std::nullopt) << "another session";
    EXPECT_EQ(outcomes.find(4, 0), std::nullopt);
}

TEST(SessionOutcomes, OnlyTheLastWindowIsRemembered) {
    SessionOutcomes outcomes;
    const auto window = static_cast<std::int64_t>(SessionOutcomes::kWindow);
    for (std::int64_t seq = 1; seq <= window + 10; ++seq) {
        outcomes.record(1, seq, CommandResultCode::SUCCESS);
    }
    EXPECT_EQ(outcomes.find(1, 10), std::nullopt) << "the oldest ten have gone";
    EXPECT_EQ(outcomes.find(1, 11), CommandResultCode::SUCCESS) << "the oldest still held";
    EXPECT_EQ(outcomes.find(1, window + 10), CommandResultCode::SUCCESS);
}

TEST(SessionOutcomes, ASnapshotKeepsWhatAWrappedWindowHeld) {
    SessionOutcomes outcomes;
    const auto window = static_cast<std::int64_t>(SessionOutcomes::kWindow);
    for (std::int64_t seq = 1; seq <= 3 * window + 5; ++seq) {
        outcomes.record(8, seq,
                        seq % 2 == 0 ? CommandResultCode::SUCCESS
                                     : CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    }
    outcomes.record(-2, 1, CommandResultCode::SUCCESS);

    BytesWriter out;
    outcomes.write_snapshot(out);
    SessionOutcomes back;
    BytesReader in{out.bytes()};
    ASSERT_TRUE(back.read_snapshot(in));

    EXPECT_EQ(back.state_hash(), outcomes.state_hash());
    for (std::int64_t seq = 1; seq <= 3 * window + 5; ++seq) {
        EXPECT_EQ(back.find(8, seq), outcomes.find(8, seq)) << seq;
    }
    EXPECT_EQ(back.find(-2, 1), CommandResultCode::SUCCESS);

    back.record(8, 3 * window + 6, CommandResultCode::SUCCESS);
    outcomes.record(8, 3 * window + 6, CommandResultCode::SUCCESS);
    EXPECT_EQ(back.state_hash(), outcomes.state_hash());
}

TEST(SessionOutcomes, ADamagedSnapshotIsRefused) {
    SessionOutcomes outcomes;
    outcomes.record(1, 1, CommandResultCode::SUCCESS);
    BytesWriter out;
    outcomes.write_snapshot(out);
    std::vector<std::byte> cut(out.bytes().begin(), out.bytes().end() - 2);
    BytesReader in{cut};
    SessionOutcomes back;
    EXPECT_FALSE(back.read_snapshot(in));
}

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kSymbol = 240;
constexpr std::int64_t kUid = 100;

CoreSymbolSpecification symbol() {
    return CoreSymbolSpecification{.base_scale_k = 100,
                                   .quote_scale_k = 10,
                                   .taker_fee = 2,
                                   .maker_fee = 1,
                                   .symbol_id = kSymbol,
                                   .base_currency = kXbt,
                                   .quote_currency = kUsd,
                                   .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
}

OrderCommand add_user(std::int64_t uid) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ADD_USER;
    cmd.uid = uid;
    return cmd;
}

OrderCommand deposit(std::int64_t uid,
                     std::int32_t currency,
                     std::int64_t amount,
                     std::int64_t transaction) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = uid;
    cmd.symbol = currency;
    cmd.price = amount;
    cmd.order_id = transaction;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    return cmd;
}

OrderCommand bid(std::int64_t uid, std::int64_t order_id, std::int64_t price, std::int64_t size) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.uid = uid;
    cmd.symbol = kSymbol;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::GTC;
    cmd.price = price;
    cmd.reserve_bid_price = price;
    cmd.size = size;
    cmd.order_id = order_id;
    return cmd;
}

OrderCommand identified(OrderCommand cmd, std::int32_t session, std::int64_t seq) {
    cmd.session_id = session;
    cmd.client_seq = seq;
    return cmd;
}

class SessionsPartStorage final : public SnapshotStorage {
public:
    enum class Outcomes { KEPT, NOT_WRITTEN, DAMAGED, LOST };
    Outcomes outcomes = Outcomes::KEPT;
    bool damage_sequences = false;
    std::set<SnapshotModule> refused;

    [[nodiscard]] bool store(std::int64_t id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        if ((is_outcomes(module, instance) && outcomes == Outcomes::NOT_WRITTEN)
            || refused.contains(module)) {
            return false;
        }
        return inner_.store(id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        if ((is_outcomes(module, instance) && outcomes != Outcomes::KEPT)
            || (module == SnapshotModule::SESSIONS && instance == 0 && damage_sequences)) {
            return std::nullopt;
        }
        return inner_.load(id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        if (is_outcomes(module, instance) && outcomes == Outcomes::LOST) {
            return false;
        }
        return inner_.exists(id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t id) override { return inner_.start_journal(id); }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return inner_.append_journal(block);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t id) override {
        return inner_.read_journal(id);
    }
    [[nodiscard]] bool discard_journal(std::int64_t id) override {
        return inner_.discard_journal(id);
    }

private:
    static bool is_outcomes(SnapshotModule module, std::int32_t instance) {
        return module == SnapshotModule::SESSIONS && instance == 1;
    }
    MemorySnapshotStorage inner_;
};

struct Answer {
    OrderCommandType command;
    CommandResultCode code;
    std::int32_t session;
    std::int64_t seq;
};

class Sessions : public ::testing::Test {
protected:
    std::unique_ptr<PipelinedExchangeCore> make(SnapshotStorage* storage,
                                                std::int32_t risk = 1,
                                                std::int32_t matching = 1) {
        auto core = std::make_unique<PipelinedExchangeCore>(
            ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 256,
                                                 .matching_shards = matching,
                                                 .risk_shards = risk,
                                                 .journaling_enabled = storage != nullptr,
                                                 .msgs_in_group_limit = 16});
        if (storage != nullptr) {
            core->set_storage(*storage);
        }
        core->set_results_handler([this](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.command == OrderCommandType::SHUTDOWN_SIGNAL) {
                return;
            }
            answers_.push_back({cmd.command, cmd.result_code, cmd.session_id, cmd.client_seq});
        });
        EXPECT_EQ(core->add_symbol(symbol()), CommandResultCode::SUCCESS);
        return core;
    }

    static void send(PipelinedExchangeCore& core, const std::vector<OrderCommand>& stream) {
        std::int64_t last = -1;
        testing::PipelinedFeed feed{core};
        for (const OrderCommand& cmd : stream) {
            last = feed.send(cmd);
        }
        ASSERT_TRUE(core.await(last));
    }

    static std::vector<OrderCommand> setup() {
        return {add_user(kUid), deposit(kUid, kUsd, 1'000'000'000, 1),
                deposit(kUid, kXbt, 1'000'000, 2)};
    }

    std::vector<Answer> answers_;
};

TEST_F(Sessions, ADuplicateIsNotExecutedTwice) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());

    const OrderCommand once = identified(deposit(kUid, kUsd, 500, 3), 7, 1);
    send(*core, {once, once});
    core->stop();

    const UserProfile* profile = core->profile(kUid);
    ASSERT_NE(profile, nullptr);
    UserProfile reference = *profile;

    auto fresh = make(nullptr);
    fresh->start();
    send(*fresh, setup());
    send(*fresh, {deposit(kUid, kUsd, 500, 3)});
    fresh->stop();
    EXPECT_EQ(core->profile(kUid)->state_hash(), fresh->profile(kUid)->state_hash())
        << "the core that was sent it twice is where the one that was sent it once is";
    static_cast<void>(reference);
}

TEST_F(Sessions, ADuplicateIsAnsweredWithTheOutcomeOfTheFirst) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    answers_.clear();

    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.uid = kUid;
    cancel.symbol = kSymbol;
    cancel.order_id = 4'242;
    send(*core, {identified(cancel, 3, 1), identified(cancel, 3, 1)});
    send(*core, {identified(cancel, 3, 1)});
    core->stop();

    ASSERT_EQ(answers_.size(), 3U);
    EXPECT_EQ(answers_[0].command, OrderCommandType::CANCEL_ORDER);
    EXPECT_EQ(answers_[0].code, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    for (std::size_t i = 1; i < 3; ++i) {
        EXPECT_EQ(answers_[i].command, OrderCommandType::NOP)
            << "a duplicate is answered as the nothing it was made";
        EXPECT_EQ(answers_[i].code, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
        EXPECT_EQ(answers_[i].session, 3);
        EXPECT_EQ(answers_[i].seq, 1);
    }
}

TEST_F(Sessions, ADuplicateWhoseOutcomeWasForgottenSaysSo) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    answers_.clear();

    std::vector<OrderCommand> stream;
    const auto window = static_cast<std::int64_t>(SessionOutcomes::kWindow);
    for (std::int64_t seq = 1; seq <= window + 4; ++seq) {
        stream.push_back(identified(deposit(kUid, kUsd, 1, 100 + seq), 5, seq));
    }
    stream.push_back(identified(deposit(kUid, kUsd, 1, 999), 5, 1));
    send(*core, stream);
    core->stop();

    ASSERT_EQ(answers_.size(), stream.size());
    EXPECT_EQ(answers_.back().code, CommandResultCode::SESSION_DUPLICATE_OUTCOME_UNKNOWN);
}

TEST_F(Sessions, ACommandWithoutAnIdentityIsNeverADuplicate) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    answers_.clear();
    send(*core, {deposit(kUid, kUsd, 1, 10), deposit(kUid, kUsd, 1, 11),
                 identified(deposit(kUid, kUsd, 1, 12), 6, 0),
                 identified(deposit(kUid, kUsd, 1, 13), 6, 0)});
    core->stop();
    ASSERT_EQ(answers_.size(), 4U);
    for (const Answer& answer : answers_) {
        EXPECT_EQ(answer.command, OrderCommandType::BALANCE_ADJUSTMENT);
        EXPECT_EQ(answer.code, CommandResultCode::SUCCESS);
    }
    EXPECT_EQ(core->session_sequences().size(), 0U);
}

TEST_F(Sessions, TwoSessionsKeepTheirOwnNumbers) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    answers_.clear();
    send(*core, {identified(deposit(kUid, kUsd, 1, 10), 1, 1),
                 identified(deposit(kUid, kUsd, 1, 11), 2, 1)});
    core->stop();
    ASSERT_EQ(answers_.size(), 2U);
    EXPECT_EQ(answers_[0].command, OrderCommandType::BALANCE_ADJUSTMENT);
    EXPECT_EQ(answers_[1].command, OrderCommandType::BALANCE_ADJUSTMENT);
}

TEST_F(Sessions, AResetForgetsEverySession) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    send(*core, {identified(deposit(kUid, kUsd, 1, 10), 1, 1)});
    OrderCommand reset{};
    reset.command = OrderCommandType::RESET;
    send(*core, {reset});
    ASSERT_EQ(core->add_symbol(symbol()), CommandResultCode::SUCCESS);
    answers_.clear();
    send(*core, {add_user(kUid), deposit(kUid, kUsd, 100, 1),
                 identified(deposit(kUid, kUsd, 1, 10), 1, 1)});
    core->stop();
    ASSERT_EQ(answers_.size(), 3U);
    EXPECT_EQ(answers_[2].command, OrderCommandType::BALANCE_ADJUSTMENT)
        << "number 1 is new again after a reset";
    EXPECT_EQ(core->session_sequences().highest(1), 1);
}

TEST_F(Sessions, AJournalReplayRebuildsTheTablesAndRunsNoDuplicate) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    StateHash profile_hash{};
    StateHash sequences_hash{};
    StateHash outcomes_hash{};
    {
        auto core = make(&storage);
        core->start();
        send(*core, setup());
        ASSERT_EQ(core->snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
        const OrderCommand first = identified(deposit(kUid, kUsd, 500, 3), 7, 1);
        send(*core, {first, identified(bid(kUid, 1, 1'000, 1), 7, 2), first,
                     identified(deposit(kUid, kUsd, 9, 4), 8, 1), first});
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        profile_hash = core->profile(kUid)->state_hash();
        sequences_hash = core->session_sequences().state_hash();
        outcomes_hash = core->session_outcomes().state_hash();
        EXPECT_EQ(core->session_sequences().highest(7), 2);
        EXPECT_EQ(core->session_sequences().highest(8), 1);
    }

    auto restored = make(&storage);
    ASSERT_TRUE(restored->recover(1));
    EXPECT_EQ(restored->profile(kUid)->state_hash(), profile_hash)
        << "the duplicates were not run again";
    EXPECT_EQ(restored->session_sequences().state_hash(), sequences_hash);
    EXPECT_EQ(restored->session_outcomes().state_hash(), outcomes_hash);
}

TEST_F(Sessions, ASessionsPartThatCannotBeReadIsRefused) {
    for (const bool sequences : {false, true}) {
        SessionsPartStorage storage;
        ASSERT_TRUE(storage.start_journal(0));
        {
            auto core = make(&storage);
            core->start();
            send(*core, setup());
            send(*core, {identified(deposit(kUid, kUsd, 500, 3), 7, 1)});
            ASSERT_EQ(core->snapshot(2, 1'700'000'000'000), CommandResultCode::SUCCESS);
            core->stop();
            ASSERT_FALSE(core->failed()) << core->failure().what;
        }
        storage.damage_sequences = sequences;
        storage.outcomes = sequences ? SessionsPartStorage::Outcomes::KEPT
                                     : SessionsPartStorage::Outcomes::DAMAGED;
        auto restored = make(&storage);
        EXPECT_FALSE(restored->recover(2, false)) << (sequences ? "sequences" : "outcomes");
    }
}

TEST_F(Sessions, ASnapshotWithOneSessionsPartAndNotTheOtherIsRefused) {
    SessionsPartStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make(&storage);
        core->start();
        send(*core, setup());
        ASSERT_EQ(core->snapshot(2, 1'700'000'000'000), CommandResultCode::SUCCESS);
        core->stop();
    }
    storage.outcomes = SessionsPartStorage::Outcomes::LOST;
    auto restored = make(&storage);
    EXPECT_FALSE(restored->recover(2, false));
}

struct LiveState {
    decltype(StateHashReport::hashes) core;
    StateHash sequences{};
    StateHash outcomes{};
    friend bool operator==(const LiveState&, const LiveState&) = default;
};

LiveState live_state(const PipelinedExchangeCore& core) {
    return {core.state_hash_stopped().hashes, core.session_sequences().state_hash(),
            core.session_outcomes().state_hash()};
}

TEST_F(Sessions, ASnapshotWithAPartThatCannotBeWrittenFailsAndTheCoreGoesOn) {
    struct Case {
        const char* what;
        std::function<void(SessionsPartStorage&)> refuse;
    };
    const std::vector<Case> cases{
        {"outcomes",
         [](SessionsPartStorage& s) { s.outcomes = SessionsPartStorage::Outcomes::NOT_WRITTEN; }},
        {"descriptor", [](SessionsPartStorage& s) { s.refused = {SnapshotModule::DESCRIPTOR}; }},
        {"sequences", [](SessionsPartStorage& s) { s.refused = {SnapshotModule::SESSIONS}; }},
        {"matching half",
         [](SessionsPartStorage& s) { s.refused = {SnapshotModule::MATCHING_ENGINE}; }},
    };
    for (const Case& refused : cases) {
        SessionsPartStorage storage;
        ASSERT_TRUE(storage.start_journal(0));
        LiveState live;
        {
            auto core = make(&storage, 2, 2);
            core->start();
            send(*core, setup());
            ASSERT_EQ(core->snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
            send(*core, {identified(deposit(kUid, kUsd, 500, 3), 7, 1)});
            refused.refuse(storage);
            EXPECT_NE(core->snapshot(2, 1'700'000'000'001), CommandResultCode::SUCCESS)
                << refused.what;
            storage.outcomes = SessionsPartStorage::Outcomes::KEPT;
            storage.refused.clear();
            send(*core, {identified(bid(kUid, 1, 1'000, 1), 7, 2),
                         identified(deposit(kUid, kUsd, 9, 4), 8, 1)});
            core->stop();
            ASSERT_FALSE(core->failed()) << refused.what << ": " << core->failure().what;
            live = live_state(*core);
        }
        EXPECT_FALSE(storage.exists(2, SnapshotModule::DESCRIPTOR, 0)) << refused.what;
        EXPECT_FALSE(make(&storage, 2, 2)->recover(2)) << refused.what << ": not whole";
        auto restored = make(&storage, 2, 2);
        ASSERT_TRUE(restored->recover(1)) << refused.what;
        EXPECT_EQ(live_state(*restored), live) << refused.what;
    }
}

TEST_F(Sessions, ACrashBetweenTheJournalsMoveAndTheLastPartsIsRecoveredThroughIt) {
    SessionsPartStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    LiveState live;
    {
        auto core = make(&storage, 2, 2);
        core->start();
        send(*core, setup());
        ASSERT_EQ(core->snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
        send(*core, {identified(deposit(kUid, kUsd, 500, 3), 7, 1)});
        storage.outcomes = SessionsPartStorage::Outcomes::NOT_WRITTEN;
        EXPECT_NE(core->snapshot(2, 1'700'000'000'001), CommandResultCode::SUCCESS);
        core->stop();
        live = live_state(*core);
    }
    storage.outcomes = SessionsPartStorage::Outcomes::KEPT;
    ASSERT_TRUE(storage.exists(2, SnapshotModule::RISK_ENGINE, 0))
        << "the journal moved to its base";

    auto restored = make(&storage, 2, 2);
    ASSERT_TRUE(restored->recover(1));
    EXPECT_EQ(live_state(*restored), live);
    restored->start();
    send(*restored,
         {identified(bid(kUid, 1, 1'000, 1), 7, 2), identified(deposit(kUid, kUsd, 9, 4), 8, 1)});
    restored->stop();
    ASSERT_FALSE(restored->failed()) << restored->failure().what;
    live = live_state(*restored);

    auto again = make(&storage, 2, 2);
    ASSERT_TRUE(again->recover(1));
    EXPECT_EQ(live_state(*again), live) << "what the restored core journaled is in the chain";
    auto bare = make(&storage, 2, 2);
    ASSERT_TRUE(bare->recover(1, false));
    bare->start();
    send(*bare, {identified(deposit(kUid, kUsd, 5, 9), 9, 1)});
    EXPECT_NE(bare->snapshot(2, 1'700'000'000'002), CommandResultCode::SUCCESS)
        << "2's parts are there";
    bare->stop();
    auto after_bare = make(&storage, 2, 2);
    ASSERT_TRUE(after_bare->recover(1));
    EXPECT_EQ(live_state(*after_bare), live_state(*bare));
}

TEST_F(Sessions, ASnapshotThatWroteNothingIsTakenAgainUnderItsId) {
    SessionsPartStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make(&storage, 2, 2);
        core->start();
        send(*core, setup());
        ASSERT_EQ(core->snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
        send(*core, {identified(deposit(kUid, kUsd, 500, 3), 7, 1)});
        storage.refused = {SnapshotModule::RISK_ENGINE, SnapshotModule::MATCHING_ENGINE,
                           SnapshotModule::SESSIONS};
        EXPECT_NE(core->snapshot(2, 1'700'000'000'001), CommandResultCode::SUCCESS);
        core->stop();
    }
    storage.refused.clear();
    LiveState live;
    {
        auto core = make(&storage, 2, 2);
        ASSERT_TRUE(core->recover(1));
        core->start();
        send(*core, {identified(bid(kUid, 1, 1'000, 1), 7, 2)});
        ASSERT_EQ(core->snapshot(2, 1'700'000'000'002), CommandResultCode::SUCCESS);
        send(*core, {identified(deposit(kUid, kUsd, 9, 4), 8, 1)});
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        live = live_state(*core);
    }
    for (const std::int64_t from : {1, 2}) {
        auto restored = make(&storage, 2, 2);
        ASSERT_TRUE(restored->recover(from)) << from;
        EXPECT_EQ(live_state(*restored), live) << from;
    }
    const std::optional<std::vector<std::byte>> journal = storage.read_journal(2);
    ASSERT_TRUE(journal.has_value());
    std::vector<OrderCommandType> records;
    EXPECT_EQ(read_journal(*journal, [&records](const OrderCommand& cmd,
                                                std::int64_t) { records.push_back(cmd.command); }),
              JournalEnd::CLEAN);
    EXPECT_EQ(records, std::vector<OrderCommandType>{OrderCommandType::BALANCE_ADJUSTMENT});
}

TEST_F(Sessions, ARecoveryFromAnOlderSnapshotJournalsWhereTheNewerOneLooks) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make(&storage, 2, 2);
        core->start();
        send(*core, setup());
        ASSERT_EQ(core->snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
        send(*core, {identified(deposit(kUid, kUsd, 500, 3), 7, 1)});
        ASSERT_EQ(core->snapshot(2, 1'700'000'000'001), CommandResultCode::SUCCESS);
        core->stop();
    }
    LiveState live;
    {
        auto core = make(&storage, 2, 2);
        ASSERT_TRUE(core->recover(1));
        core->start();
        send(*core, {identified(bid(kUid, 1, 1'000, 1), 7, 2),
                     identified(deposit(kUid, kUsd, 9, 4), 8, 1)});
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        live = live_state(*core);
    }
    for (const std::int64_t from : {1, 2}) {
        auto restored = make(&storage, 2, 2);
        ASSERT_TRUE(restored->recover(from)) << from;
        EXPECT_EQ(live_state(*restored), live) << from;
    }
}

TEST_F(Sessions, ASnapshotCarriesTheTablesAcrossARestart) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    StateHash sequences_hash{};
    StateHash outcomes_hash{};
    {
        auto core = make(&storage, 2, 2);
        core->start();
        send(*core, setup());
        send(*core, {identified(deposit(kUid, kUsd, 500, 3), 7, 1),
                     identified(bid(kUid, 1, 1'000, 1), 7, 2),
                     identified(deposit(kUid, kUsd, 9, 4), 8, 1)});
        ASSERT_EQ(core->snapshot(2, 1'700'000'000'000), CommandResultCode::SUCCESS);
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        sequences_hash = core->session_sequences().state_hash();
        outcomes_hash = core->session_outcomes().state_hash();
    }

    auto restored = make(&storage, 2, 2);
    ASSERT_TRUE(restored->recover(2, false));
    EXPECT_EQ(restored->session_sequences().state_hash(), sequences_hash);
    EXPECT_EQ(restored->session_outcomes().state_hash(), outcomes_hash);

    restored->start();
    answers_.clear();
    send(*restored, {identified(deposit(kUid, kUsd, 500, 3), 7, 1)});
    restored->stop();
    ASSERT_EQ(answers_.size(), 1U);
    EXPECT_EQ(answers_[0].command, OrderCommandType::NOP);
    EXPECT_EQ(answers_[0].code, CommandResultCode::SUCCESS)
        << "what the first came to, remembered across the restart";
}

TEST_F(Sessions, AShardedCoreAgreesWithAnUnshardedOneOnWhatItDeduplicated) {
    auto run = [this](std::int32_t risk, std::int32_t matching) {
        auto core = make(nullptr, risk, matching);
        core->start();
        send(*core, setup());
        std::vector<OrderCommand> stream;
        for (std::int64_t seq = 1; seq <= 40; ++seq) {
            stream.push_back(identified(deposit(kUid, kUsd, seq, 100 + seq),
                                        static_cast<std::int32_t>(1 + seq % 3), (seq + 2) / 3));
            stream.push_back(identified(deposit(kUid, kUsd, seq, 100 + seq),
                                        static_cast<std::int32_t>(1 + seq % 3), (seq + 2) / 3));
        }
        send(*core, stream);
        core->stop();
        return std::pair{core->profile(kUid)->state_hash(), core->session_sequences().state_hash()};
    };
    EXPECT_EQ(run(1, 1), run(2, 4));
}

BytesWriter handmade(std::int32_t instance) {
    BytesWriter out;
    write_snapshot(
        out,
        SnapshotHeader{.module = SnapshotModule::SESSIONS, .shard_id = instance, .shard_mask = 0});
    return out;
}

TEST(SessionSequences, ANumberBelowOneInASnapshotIsDamage) {
    for (const std::int64_t bad : {std::int64_t{0}, std::int64_t{-5}}) {
        BytesWriter out = handmade(0);
        out.write_i32(1);
        out.write_i32(3);
        out.write_i64(bad);
        BytesReader in{out.bytes()};
        SessionSequences back;
        EXPECT_FALSE(back.read_snapshot(in)) << bad;
    }
}

TEST(SessionSequences, TheBytesDoNotDependOnTheOrderTheTableWasFilledIn) {
    SessionSequences up;
    SessionSequences down;
    for (std::int32_t session = 1; session <= 300; ++session) {
        ASSERT_TRUE(up.admit(session, session));
        ASSERT_TRUE(down.admit(301 - session, 301 - session));
    }
    BytesWriter x;
    BytesWriter y;
    up.write_snapshot(x);
    down.write_snapshot(y);
    EXPECT_EQ(x.bytes(), y.bytes());
}

TEST(SessionOutcomes, TheBytesDoNotDependOnTheOrderTheTableWasFilledIn) {
    SessionOutcomes up;
    SessionOutcomes down;
    for (std::int32_t session = 1; session <= 300; ++session) {
        up.record(session, 1, CommandResultCode::SUCCESS);
        down.record(301 - session, 1, CommandResultCode::SUCCESS);
    }
    BytesWriter x;
    BytesWriter y;
    up.write_snapshot(x);
    down.write_snapshot(y);
    EXPECT_EQ(x.bytes(), y.bytes());
}

TEST(SessionOutcomes, TheCodeIsPartOfTheHash) {
    SessionOutcomes a;
    SessionOutcomes b;
    a.record(1, 1, CommandResultCode::SUCCESS);
    b.record(1, 1, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_NE(a.state_hash(), b.state_hash());
}

TEST(SessionOutcomes, ANumberBelowOneIsNotRecorded) {
    SessionOutcomes outcomes;
    outcomes.record(1, 0, CommandResultCode::SUCCESS);
    outcomes.record(1, -1, CommandResultCode::SUCCESS);
    EXPECT_EQ(outcomes.size(), 0U);
}

TEST(SessionOutcomes, DamageInASnapshotIsRefused) {
    {
        BytesWriter out = handmade(1);
        out.write_i32(1);
        out.write_i32(3);
        out.write_i32(1);
        out.write_i64(0);
        out.write_i32(to_code(CommandResultCode::SUCCESS));
        BytesReader in{out.bytes()};
        SessionOutcomes back;
        EXPECT_FALSE(back.read_snapshot(in));
    }
    {
        BytesWriter out = handmade(1);
        out.write_i32(1);
        out.write_i32(3);
        out.write_i32(1);
        out.write_i64(1);
        out.write_i32(-123'456);
        BytesReader in{out.bytes()};
        SessionOutcomes back;
        EXPECT_FALSE(back.read_snapshot(in));
    }
}

TEST(SessionOutcomes, ReadingReplacesWhatWasThere) {
    SessionOutcomes held;
    held.record(1, 1, CommandResultCode::SUCCESS);
    SessionOutcomes other;
    other.record(2, 1, CommandResultCode::SUCCESS);
    BytesWriter out;
    other.write_snapshot(out);
    BytesReader in{out.bytes()};
    ASSERT_TRUE(held.read_snapshot(in));
    EXPECT_EQ(held.size(), 1U);
    EXPECT_EQ(held.find(1, 1), std::nullopt);
    EXPECT_EQ(held.find(2, 1), CommandResultCode::SUCCESS);
}

TEST_F(Sessions, ACommandTheJournalDoesNotHoldIsNotDeduplicated) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    answers_.clear();
    OrderCommand book{};
    book.command = OrderCommandType::ORDER_BOOK_REQUEST;
    book.symbol = kSymbol;
    book.size = 5;
    send(*core, {identified(book, 4, 1), identified(book, 4, 1)});
    core->stop();
    ASSERT_EQ(answers_.size(), 2U);
    EXPECT_EQ(answers_[0].command, OrderCommandType::ORDER_BOOK_REQUEST);
    EXPECT_EQ(answers_[1].command, OrderCommandType::ORDER_BOOK_REQUEST)
        << "a query is not a duplicate";
    EXPECT_EQ(core->session_sequences().size(), 0U);
    EXPECT_EQ(core->session_outcomes().size(), 0U);
}

TEST_F(Sessions, AResetEmptiesBothTables) {
    auto core = make(nullptr);
    core->start();
    send(*core, setup());
    send(*core, {identified(deposit(kUid, kUsd, 1, 10), 9, 1)});
    ASSERT_EQ(core->session_sequences().size(), 1U);
    OrderCommand reset{};
    reset.command = OrderCommandType::RESET;
    send(*core, {reset});
    core->stop();
    EXPECT_EQ(core->session_sequences().size(), 0U);
    EXPECT_EQ(core->session_outcomes().size(), 0U);
}

TEST_F(Sessions, AReplayForgetsTheSessionsAtAReset) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    StateHash live{};
    {
        auto core = make(&storage);
        core->start();
        send(*core, setup());
        ASSERT_EQ(core->snapshot(1, 1'700'000'000'000), CommandResultCode::SUCCESS);
        send(*core, {identified(deposit(kUid, kUsd, 1, 10), 7, 1)});
        OrderCommand reset{};
        reset.command = OrderCommandType::RESET;
        send(*core, {reset});
        send(*core, {add_user(kUid), identified(deposit(kUid, kUsd, 77, 11), 7, 1)});
        core->stop();
        ASSERT_FALSE(core->failed()) << core->failure().what;
        live = core->profile(kUid)->state_hash();
        EXPECT_EQ(core->session_sequences().highest(7), 1);
    }
    auto restored = make(&storage);
    ASSERT_TRUE(restored->recover(1));
    EXPECT_EQ(restored->profile(kUid)->state_hash(), live)
        << "number 1 of session 7 is new again after the reset";
    EXPECT_EQ(restored->session_outcomes().size(), 1U);
}

} // namespace
} // namespace oeme::core
