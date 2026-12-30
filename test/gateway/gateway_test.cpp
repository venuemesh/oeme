// SPDX-License-Identifier: Apache-2.0

#include "oeme/gateway/answer_queue.hpp"
#include "oeme/gateway/dispatch.hpp"
#include "oeme/gateway/feed.hpp"
#include "oeme/gateway/out_buffer.hpp"
#include "oeme/gateway/router.hpp"
#include "oeme/gateway/sessions.hpp"

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"

#include "oeme/wire/admin.hpp"
#include "oeme/wire/feed.hpp"
#include "oeme/wire/order_entry.hpp"

#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <poll.h>

#include <array>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <thread>
#include <vector>

namespace oeme::gateway {
namespace {

using core::CommandResultCode;
using core::MatcherEventType;
using core::OrderAction;
using core::OrderCommand;
using core::OrderCommandType;

TEST(Wire, ABodyIsItsStructAndAFrameReadsBackOnlyAsItsOwnType) {
    const wire::NewOrder order{.client_seq = 7,
                               .cl_ord_id = 42,
                               .symbol = 240,
                               .side = wire::kBid,
                               .type = wire::kIoc,
                               .price = 1'000,
                               .size = 3,
                               .expire_time = -1};
    std::array<std::byte, wire::kFrameLength<wire::NewOrder>> frame{};
    EXPECT_EQ(wire::put(frame.data(), order, wire::kSentAgain), 80U);
    const wire::Header header = wire::header_of(frame.data());
    EXPECT_EQ(header.length, 80U);
    EXPECT_EQ(header.type, 10);
    EXPECT_EQ(header.flags, wire::kSentAgain);
    // Little-endian, at the table's offsets: client_seq first, the price at 24.
    EXPECT_EQ(frame[8], std::byte{7});
    EXPECT_EQ(frame[8 + 24], std::byte{0xE8});
    EXPECT_EQ(frame[8 + 25], std::byte{0x03});

    const auto back = wire::as<wire::NewOrder>(frame);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->cl_ord_id, 42);
    EXPECT_EQ(back->expire_time, -1);
    EXPECT_FALSE(wire::as<wire::Cancel>(frame).has_value());
    EXPECT_FALSE(wire::as<wire::NewOrder>(std::span<const std::byte>{frame}.first(79)).has_value());

    std::array<std::byte, wire::kFrameLength<wire::Logout>> logout{};
    EXPECT_EQ(wire::put(logout.data(), wire::Logout{}), 8U);
    EXPECT_TRUE(wire::as<wire::Logout>(logout).has_value());

    std::array<std::byte, wire::kFrameLength<wire::Move>> move{};
    wire::Move moved;
    moved.client_seq = 1;
    moved.order_id = 2;
    moved.price = 3;
    EXPECT_EQ(wire::put(move.data(), moved), wire::kFrameLength<wire::Reduce>);
    EXPECT_TRUE(wire::as<wire::Move>(move).has_value());
    EXPECT_FALSE(wire::as<wire::Reduce>(move).has_value());
}

TEST(Wire, AStreamIsCutIntoFramesAndALengthNoFrameHasIsMalformed) {
    std::vector<std::byte> bytes(2 * wire::kFrameLength<wire::Cancel>);
    wire::put(bytes.data(), wire::Cancel{.client_seq = 1});
    wire::put(bytes.data() + wire::kFrameLength<wire::Cancel>, wire::Cancel{.client_seq = 2});
    const std::span<const std::byte> all{bytes};
    EXPECT_EQ(wire::next_frame(all.first(7)).kind, wire::Next::Kind::MORE);
    EXPECT_EQ(wire::next_frame(all.first(31)).kind, wire::Next::Kind::MORE);
    const wire::Next first = wire::next_frame(all);
    EXPECT_EQ(first.kind, wire::Next::Kind::FRAME);
    EXPECT_EQ(first.length, 32U);

    for (const std::uint32_t length : {0U, 7U, static_cast<std::uint32_t>(wire::kMaxFrame) + 1}) {
        std::array<std::byte, 8> header{};
        std::memcpy(header.data(), &length, sizeof(length));
        EXPECT_EQ(wire::next_frame(header).kind, wire::Next::Kind::MALFORMED) << length;
    }
}

TEST(Wire, ASnapshotAndABatchCarryTheirLevelsAndItems) {
    const std::array<wire::Level, 2> bids{wire::Level{100, 5, 2}, wire::Level{99, 1, 1}};
    const std::array<wire::Level, 1> asks{wire::Level{101, 7, 3}};
    std::vector<std::byte> frame(wire::snapshot_length(3));
    EXPECT_EQ(wire::put_snapshot(frame.data(),
                                 wire::BookSnapshot{.symbol = 240, .seq = 17, .time = 5'000}, bids,
                                 asks),
              104U);
    const auto snapshot = wire::as_snapshot(frame);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->head.bids, 2);
    EXPECT_EQ(snapshot->head.asks, 1);
    EXPECT_EQ(snapshot->head.seq, 17);
    EXPECT_EQ(snapshot->head.time, 5'000);
    EXPECT_EQ(snapshot->level(1).price, 99);
    EXPECT_EQ(snapshot->level(2).orders, 3);
    frame.pop_back();
    EXPECT_FALSE(wire::as_snapshot(frame).has_value());

    EXPECT_EQ(wire::batch_length(0), 40U);
    EXPECT_EQ(wire::batch_length(2), 136U);
    EXPECT_LE(wire::batch_length(wire::kMaxBatchItems), wire::kMaxFrame);
    EXPECT_LE(wire::snapshot_length(2 * wire::kMaxSnapshotLevels), wire::kMaxFrame);
}

TEST(Wire, AnAdministrativeFrameCarriesItsText) {
    std::vector<std::byte> frame(sizeof(wire::Header) + sizeof(wire::AdminRequest) + 19);
    const std::size_t length = wire::put_with_text(
        frame.data(), wire::AdminRequest{.request = 5, .action = wire::AdminAction::SET},
        "metrics.jitter=true");
    EXPECT_EQ(length, frame.size());
    const auto back = wire::as_with_text<wire::AdminRequest>(frame);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->head.request, 5U);
    EXPECT_EQ(back->text, "metrics.jitter=true");
    frame.push_back(std::byte{0});
    EXPECT_FALSE(wire::as_with_text<wire::AdminRequest>(frame).has_value());
}

TEST(Wire, AnOrderIdCarriesItsSession) {
    const std::int64_t id = wire::order_id_of(3, 12'345);
    EXPECT_EQ(id, (std::int64_t{3} << 40) + 12'345);
    EXPECT_EQ(wire::session_of(id), 3U);
    EXPECT_EQ(wire::client_order_id_of(id), 12'345);
    EXPECT_EQ(wire::session_of(wire::order_id_of(wire::kMaxSession, wire::kMaxClientOrderId)),
              wire::kMaxSession);
    EXPECT_GT(wire::order_id_of(wire::kMaxSession, wire::kMaxClientOrderId), 0);
}

TEST(Wire, EveryResultHasTheCoresNameAndTheGatewaysHaveTheirs) {
    for (const auto& entry : core::EnumTraits<CommandResultCode>::entries) {
        EXPECT_EQ(wire::result_name(entry.code), entry.name) << entry.code;
    }
    EXPECT_EQ(wire::result_name(-7004), "GATEWAY_SESSION_BUSY");
    EXPECT_EQ(wire::result_name(-7009), "GATEWAY_NOT_SERVING");
    EXPECT_EQ(wire::result_name(-7012), "GATEWAY_OVERLOADED");
    EXPECT_EQ(wire::result_name(-7013), "GATEWAY_DISCONNECTED");
    EXPECT_EQ(wire::result_name(12'345), "UNKNOWN");
}

constexpr std::string_view kKeyHex =
    "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

TEST(FeedQueue, AChainTooLongForOneRecordGoesInPartsOrIsCountedLost) {
    // 64 KiB of queue: about 500 events a record. Removals go in parts; trade chains do not.
    Feed feed{FeedConfig{.address = "127.0.0.1", .queue_bytes = std::size_t{64} << 10}};
    std::string error;
    ASSERT_TRUE(feed.start(error)) << error;
    core::MatcherEventPool pool{4'096};
    const auto chain_of = [&pool](std::size_t n, core::MatcherEventType type) {
        core::EventRef head = core::kNoEvent;
        core::EventRef last = core::kNoEvent;
        for (std::size_t i = 0; i < n; ++i) {
            const core::EventRef ref = pool.acquire();
            pool[ref].event_type = type;
            pool[ref].matched_order_id = static_cast<std::int64_t>(i + 1);
            if (last == core::kNoEvent) {
                head = ref;
            } else {
                pool[last].next = ref;
            }
            last = ref;
        }
        return head;
    };
    core::OrderCommand cancel{};
    cancel.command = core::OrderCommandType::CANCEL_ALL_ORDERS;
    cancel.symbol = 7;
    cancel.result_code = core::CommandResultCode::SUCCESS;
    cancel.matcher_event = chain_of(1'200, core::MatcherEventType::REDUCE);
    feed.on_result(cancel, core::EventPoolView{pool});
    core::OrderCommand place{};
    place.command = core::OrderCommandType::PLACE_ORDER;
    place.symbol = 7;
    place.result_code = core::CommandResultCode::SUCCESS;
    place.matcher_event = chain_of(1'200, core::MatcherEventType::TRADE);
    feed.on_result(place, core::EventPoolView{pool});
    feed.stop();

    const FeedCounters c = feed.counters();
    EXPECT_EQ(c.chains_split, 1U);
    EXPECT_GE(c.commands, 3U) << "the removals did not reach the feed's books whole";
    EXPECT_EQ(c.chains_lost, 1U) << "the trades went without a word";
}

TEST(Sessions, AFileIsOneSessionALineAndEachMistakeIsNamedByItsLine) {
    const SessionsFile file = parse_sessions("# session account key rate burst cancel\n"
                                             "1 1001 "
                                             + std::string{kKeyHex}
                                             + " 10000 100 yes\n"
                                               "\n"
                                               "2 1002 "
                                             + std::string{kKeyHex}
                                             + " 0 0 no   # a comment\n"
                                               "2 1003 "
                                             + std::string{kKeyHex}
                                             + " 0 0 no\n"
                                               "0 1004 "
                                             + std::string{kKeyHex}
                                             + " 0 0 no\n"
                                               "5 1005 00ff 0 0 no\n"
                                               "6 1006 "
                                             + std::string{kKeyHex}
                                             + " 10 0 no\n"
                                               "7 1007 "
                                             + std::string{kKeyHex}
                                             + " 0 0 maybe\n"
                                               "8 1008\n");
    ASSERT_EQ(file.sessions.size(), 2U);
    EXPECT_EQ(file.sessions[0].id, 1U);
    EXPECT_EQ(file.sessions[0].account, 1001);
    wire::Key raw{};
    for (std::size_t i = 0; i < raw.size(); ++i) {
        raw[i] = static_cast<std::uint8_t>(i);
    }
    EXPECT_EQ(file.sessions[0].key, wire::stored_key(raw)) << "a key written as itself is hashed";
    EXPECT_EQ(file.warnings.size(), 1U) << "and the file warned of, once";
    EXPECT_EQ(file.sessions[0].rate, 10'000);
    EXPECT_EQ(file.sessions[0].burst, 100);
    EXPECT_TRUE(file.sessions[0].cancel_on_disconnect);
    EXPECT_FALSE(file.sessions[1].cancel_on_disconnect);
    ASSERT_EQ(file.errors.size(), 6U);
    EXPECT_EQ(file.errors[0], "line 5: session 2 is there twice");
    EXPECT_EQ(file.errors[1].substr(0, 8), "line 6: ");
    EXPECT_NE(file.errors[2].find("64 hexadecimal"), std::string::npos);
    EXPECT_NE(file.errors[3].find("a rate needs a burst"), std::string::npos);
    EXPECT_NE(file.errors[4].find("yes or no"), std::string::npos);
    EXPECT_NE(file.errors[5].find("six fields"), std::string::npos);
}

TEST(Sessions, ASeventhFieldMakesADropCopyThatMayNotCancelOnDisconnect) {
    const std::string key{kKeyHex};
    const SessionsFile file =
        parse_sessions("1 1001 " + key + " 0 0 no trade\n" + "2 0 " + key + " 0 0 no drop_copy\n"
                       + "3 1003 " + key + " 0 0 yes drop_copy\n" + "4 1004 " + key
                       + " 0 0 no copy\n" + "5 1005 " + key + " 0 0 no trade extra\n");
    ASSERT_EQ(file.sessions.size(), 2U);
    EXPECT_FALSE(file.sessions[0].drop_copy());
    EXPECT_TRUE(file.sessions[1].drop_copy());
    EXPECT_EQ(file.sessions[1].account, 0);
    ASSERT_EQ(file.errors.size(), 3U);
    EXPECT_EQ(file.errors[0].substr(0, 8), "line 3: ");
    EXPECT_NE(file.errors[1].find("trade or drop_copy"), std::string::npos);
    EXPECT_NE(file.errors[2].find("six fields"), std::string::npos);
}

TEST(Sessions, AFileOthersMayReadIsRefused) {
    test::TempFolder folder{"sessions"};
    const auto path = folder.path() / "sessions";
    std::ofstream{path} << "1 1001 " << kKeyHex << " 0 0 no\n";
    std::filesystem::permissions(path, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write
                                           | std::filesystem::perms::group_read);
    const SessionsFile refused = read_sessions(path.string());
    EXPECT_TRUE(refused.sessions.empty());
    ASSERT_EQ(refused.errors.size(), 1U);
    EXPECT_NE(refused.errors[0].find("chmod 600"), std::string::npos);
    std::filesystem::permissions(path, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write);
    const SessionsFile read = read_sessions(path.string());
    EXPECT_TRUE(read.errors.empty());
    EXPECT_EQ(read.sessions.size(), 1U);
    EXPECT_FALSE(read_sessions((folder.path() / "none").string()).errors.empty());
}

TEST(Sessions, KeysAreComparedWhole) {
    wire::Key a{};
    wire::Key b{};
    EXPECT_TRUE(same_key(a, b));
    b[31] = 1;
    EXPECT_FALSE(same_key(a, b));
    b[31] = 0;
    b[0] = 0x80;
    EXPECT_FALSE(same_key(a, b));
}

wire::Key filled_key(std::uint8_t n) {
    wire::Key key{};
    key.fill(n);
    return key;
}

TEST(Sessions, AHashedKeyIsKeptAsWrittenAndTwoKeysAreRead) {
    const std::string one = stored_key_text(wire::stored_key(filled_key(1)));
    const std::string two = stored_key_text(wire::stored_key(filled_key(2)));
    EXPECT_EQ(one.substr(0, 7), "sha256:");
    EXPECT_EQ(one.size(), 7U + 64U);
    const SessionsFile file =
        parse_sessions("1 1001 " + one + " 0 0 no\n" + "2 1002 " + one + "," + two + " 0 0 no\n"
                       + "3 1003 " + one + "," + two + "," + one + " 0 0 no\n"
                       + "4 1004 sha256:00ff 0 0 no\n" + "5 1005 " + one + ", 0 0 no\n");
    ASSERT_EQ(file.sessions.size(), 2U);
    EXPECT_TRUE(file.warnings.empty()) << "hashes are the format to write";
    EXPECT_EQ(file.sessions[0].key, wire::stored_key(filled_key(1)));
    EXPECT_FALSE(file.sessions[0].second_key.has_value());
    EXPECT_EQ(file.sessions[1].key, wire::stored_key(filled_key(1)));
    ASSERT_TRUE(file.sessions[1].second_key.has_value());
    EXPECT_EQ(*file.sessions[1].second_key, wire::stored_key(filled_key(2)));
    ASSERT_EQ(file.errors.size(), 3U) << "three keys, a short hash, an empty second key";
    for (const std::string& error : file.errors) {
        EXPECT_NE(error.find("64 hexadecimal"), std::string::npos) << error;
    }
}

TEST(Sessions, ARawKeyIsHashedAsItIsReadAndTheFileWarnedOfOnceWithoutTheHash) {
    const std::string raw{kKeyHex};
    const SessionsFile file = parse_sessions("1 1001 " + raw + " 0 0 no\n" + "2 1002 "
                                             + stored_key_text(wire::stored_key(filled_key(2)))
                                             + " 0 0 no\n" + "3 1003 " + raw + " 0 0 no\n");
    ASSERT_EQ(file.sessions.size(), 3U);
    EXPECT_TRUE(file.errors.empty());
    ASSERT_EQ(file.warnings.size(), 1U);
    EXPECT_NE(file.warnings[0].find("2 sessions"), std::string::npos) << file.warnings[0];
    EXPECT_NE(file.warnings[0].find("(1, 3)"), std::string::npos) << file.warnings[0];
    EXPECT_EQ(file.warnings[0].find(stored_key_text(file.sessions[0].key)), std::string::npos)
        << "no hash in a line the log will hold";
}

TEST(Sessions, TheSeventhFieldIsTheRole) {
    const std::string key{kKeyHex};
    const SessionsFile file = parse_sessions(
        "1 1001 " + key + " 0 0 no\n" + "2 1002 " + key + " 0 0 no trade\n" + "3 1003 " + key
        + " 0 0 yes cancel_only\n" + "4 1004 " + key + " 0 0 no read_only\n" + "5 0 " + key
        + " 0 0 no drop_copy\n" + "6 1006 " + key + " 0 0 no admin\n");
    ASSERT_EQ(file.sessions.size(), 5U);
    EXPECT_EQ(file.sessions[0].role, SessionRole::TRADE);
    EXPECT_EQ(file.sessions[1].role, SessionRole::TRADE);
    EXPECT_EQ(file.sessions[2].role, SessionRole::CANCEL_ONLY);
    EXPECT_TRUE(file.sessions[2].cancel_on_disconnect);
    EXPECT_EQ(file.sessions[3].role, SessionRole::READ_ONLY);
    EXPECT_EQ(file.sessions[4].role, SessionRole::DROP_COPY);
    EXPECT_TRUE(file.sessions[4].drop_copy());
    ASSERT_EQ(file.errors.size(), 1U);
    EXPECT_NE(file.errors[0].find("cancel_only, read_only, trade or drop_copy"), std::string::npos);
    for (const SessionRole role : {SessionRole::TRADE, SessionRole::CANCEL_ONLY,
                                   SessionRole::READ_ONLY, SessionRole::DROP_COPY}) {
        SessionRole back = SessionRole::TRADE;
        ASSERT_TRUE(role_of(role_name(role), back));
        EXPECT_EQ(back, role);
    }
}

TEST(SessionsChange, ARoleOrASecondKeyIsAChangeButADropCopyIsNotMadeOrUnmade) {
    SessionConfig trade{.id = 1, .account = 1001, .key = filled_key(1)};
    SessionConfig copy{.id = 2, .account = 0, .key = filled_key(2), .role = SessionRole::DROP_COPY};
    SessionConfig cancel_only = trade;
    cancel_only.role = SessionRole::CANCEL_ONLY;
    cancel_only.second_key = filled_key(9);
    SessionConfig now_trade = copy;
    now_trade.role = SessionRole::TRADE;
    const SessionsChange change = change_sessions({trade, copy}, {cancel_only, now_trade});
    EXPECT_EQ(change.changed, std::vector<std::uint32_t>{1});
    ASSERT_EQ(change.refused.size(), 1U);
    EXPECT_NE(change.refused[0].find("session 2 changes its kind"), std::string::npos);
    ASSERT_EQ(change.sessions.size(), 2U);
    EXPECT_EQ(change.sessions[0].role, SessionRole::CANCEL_ONLY);
    EXPECT_TRUE(change.sessions[0].second_key.has_value());
    EXPECT_TRUE(change.sessions[1].drop_copy());
}

TEST(SessionsChange, ARoleAloneOrASecondKeyAloneIsAChange) {
    const SessionConfig trade{.id = 1, .account = 1001, .key = filled_key(1)};
    const SessionConfig keyed{
        .id = 2, .account = 1002, .key = filled_key(2), .second_key = filled_key(8)};
    SessionConfig cancel_only = trade;
    cancel_only.role = SessionRole::CANCEL_ONLY;
    SessionConfig second = trade;
    second.second_key = filled_key(9);
    SessionConfig unkeyed = keyed;
    unkeyed.second_key.reset();
    SessionConfig rekeyed = keyed;
    rekeyed.second_key = filled_key(7);

    EXPECT_EQ(change_sessions({trade}, {cancel_only}).changed, std::vector<std::uint32_t>{1})
        << "the role";
    EXPECT_EQ(change_sessions({trade}, {second}).changed, std::vector<std::uint32_t>{1})
        << "a second key that comes";
    EXPECT_EQ(change_sessions({keyed}, {unkeyed}).changed, std::vector<std::uint32_t>{2})
        << "a second key that goes";
    EXPECT_EQ(change_sessions({keyed}, {rekeyed}).changed, std::vector<std::uint32_t>{2})
        << "another second key";
    EXPECT_TRUE(change_sessions({trade, keyed}, {trade, keyed}).changed.empty());
}

TEST(LoginProof, AProofChecksAgainstTheKeysHashAndNothingElse) {
    wire::Challenge challenge{};
    challenge.nonce.fill(0x5A);
    const wire::Key key = filled_key(7);
    const wire::Key stored = wire::stored_key(key);
    EXPECT_NE(stored, key);
    const wire::Key proof = wire::login_proof(key, challenge, 3, 41);
    EXPECT_NE(proof, key) << "the key does not travel as it is";
    EXPECT_TRUE(wire::login_proven(stored, challenge, 3, 41, proof));
    EXPECT_FALSE(wire::login_proven(stored, challenge, 4, 41, proof));
    EXPECT_FALSE(wire::login_proven(stored, challenge, 3, 42, proof));
    wire::Challenge other = challenge;
    other.nonce[31] ^= 1;
    EXPECT_FALSE(wire::login_proven(stored, other, 3, 41, proof));
    EXPECT_FALSE(wire::login_proven(stored, challenge, 3, 41,
                                    wire::login_proof(filled_key(8), challenge, 3, 41)));
    EXPECT_FALSE(
        wire::login_proven(stored, challenge, 3, 41, wire::login_proof(stored, challenge, 3, 41)))
        << "the file's hash is no key";
    EXPECT_FALSE(wire::login_proven(stored, challenge, 3, 41, stored));
    EXPECT_FALSE(wire::login_proven(stored, challenge, 3, 41, key));
    EXPECT_FALSE(wire::login_proven(wire::Key{}, challenge, 3, 41, proof))
        << "an unknown session's zero hash proves nothing";
}

#ifdef OEME_CONFIG_BINARY
std::string run_command(const std::string& command, const std::filesystem::path& err) {
    std::string out;
    std::FILE* pipe = ::popen((command + " 2>" + err.string()).c_str(), "r");
    if (pipe == nullptr) {
        return out;
    }
    std::array<char, 512> chunk{};
    while (std::fgets(chunk.data(), static_cast<int>(chunk.size()), pipe) != nullptr) {
        out += chunk.data();
    }
    ::pclose(pipe);
    return out;
}

TEST(OemeConfig, NewSessionPrintsALineWithTheHashAndTheKeyApart) {
    test::TempFolder folder{"new_session"};
    const auto err = folder.path() / "err";
    const std::string line = run_command(
        std::string{OEME_CONFIG_BINARY} + " new-session 7 1007 rate=10 role=cancel_only", err);
    std::ifstream in{err};
    std::string said;
    std::getline(in, said);
    const std::string prefix = "key for session 7: ";
    ASSERT_EQ(said.substr(0, prefix.size()), prefix) << said;
    const std::string key_hex = said.substr(prefix.size());
    ASSERT_EQ(key_hex.size(), 64U);
    EXPECT_EQ(line.find(key_hex), std::string::npos) << "the key is not in the line";

    const SessionsFile file = parse_sessions(line);
    ASSERT_TRUE(file.errors.empty()) << line;
    EXPECT_TRUE(file.warnings.empty()) << line;
    ASSERT_EQ(file.sessions.size(), 1U);
    const SessionConfig& s = file.sessions[0];
    EXPECT_EQ(s.id, 7U);
    EXPECT_EQ(s.account, 1007);
    EXPECT_EQ(s.rate, 10);
    EXPECT_EQ(s.burst, 10) << "a rate alone has itself as its burst";
    EXPECT_FALSE(s.cancel_on_disconnect);
    EXPECT_EQ(s.role, SessionRole::CANCEL_ONLY);
    const SessionsFile raw = parse_sessions("7 1007 " + key_hex + " 0 0 no\n");
    ASSERT_EQ(raw.sessions.size(), 1U);
    EXPECT_EQ(raw.sessions[0].key, s.key);

    EXPECT_EQ(run_command(std::string{OEME_CONFIG_BINARY} + " hash-key " + key_hex, err),
              stored_key_text(s.key) + "\n");
    const std::string again =
        run_command(std::string{OEME_CONFIG_BINARY} + " new-session 7 1007", err);
    EXPECT_NE(again, line);
    EXPECT_EQ(run_command(std::string{OEME_CONFIG_BINARY} + " new-session 7 1007 role=admin", err),
              "");
}
#endif

std::vector<SessionConfig> sessions_of(std::initializer_list<std::uint32_t> ids) {
    std::vector<SessionConfig> sessions;
    for (const std::uint32_t id : ids) {
        sessions.push_back(SessionConfig{.id = id, .account = 1000 + id});
    }
    return sessions;
}

class RouterTest : public ::testing::Test {
protected:
    core::MatcherEventPool pool{64};
    Dispatch dispatch{sessions_of({1, 2, 5}), 0, 0};
    std::vector<Answer> out;

    static constexpr std::int64_t id(std::uint32_t session, std::int64_t n) {
        return wire::order_id_of(session, n);
    }

    core::EventRef chain(std::initializer_list<core::MatcherTradeEvent> events) {
        core::EventRef head = core::kNoEvent;
        core::EventRef last = core::kNoEvent;
        for (const core::MatcherTradeEvent& event : events) {
            const core::EventRef ref = pool.acquire();
            pool[ref] = event;
            pool[ref].next = core::kNoEvent;
            if (last == core::kNoEvent) {
                head = ref;
            } else {
                pool[last].next = ref;
            }
            last = ref;
        }
        return head;
    }

    void run(const OrderCommand& cmd) {
        out.clear();
        dispatch.dispatch(cmd, core::EventPoolView{pool},
                          [this](const Answer& a) { out.push_back(a); });
    }

    template <class M>
    M at(std::size_t i) const {
        const Answer& a = out.at(i);
        const auto m = wire::as<M>(std::span<const std::byte>{a.frame.data(), a.length});
        EXPECT_TRUE(m.has_value()) << "message " << i << " is not the type asked for";
        return m.value_or(M{});
    }
};

TEST_F(RouterTest, AnAckGoesToTheSessionThatSentTheCommandAndToNoOtherSource) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ORDER;
    cmd.order_id = id(2, 9);
    cmd.session_id = 2;
    cmd.client_seq = 77;
    cmd.result_code = CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    cmd.matching_shard = 3;
    cmd.set_shard_sequence((std::int64_t{1} << 33) + 5);
    run(cmd);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].session, 2U);
    const auto ack = at<wire::Ack>(0);
    EXPECT_EQ(ack.out_seq, 0U);
    EXPECT_EQ(ack.client_seq, 77U);
    EXPECT_EQ(ack.order_id, id(2, 9));
    EXPECT_EQ(ack.result, -3002);
    EXPECT_EQ(ack.shard, 3);
    EXPECT_EQ(ack.shard_seq, (std::int64_t{1} << 33) + 5);

    cmd.session_id = 0;
    run(cmd);
    EXPECT_TRUE(out.empty());
    cmd.session_id = 3;
    run(cmd);
    EXPECT_TRUE(out.empty());
}

TEST_F(RouterTest, ATradeFillsTheTakerAndTheMakerEachInItsOwnSession) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = id(1, 100);
    cmd.session_id = 1;
    cmd.client_seq = 3;
    cmd.action = OrderAction::BID;
    cmd.symbol = 240;
    cmd.result_code = CommandResultCode::SUCCESS;
    cmd.matcher_event = chain({
        {.price = 50,
         .size = 2,
         .matched_order_id = id(5, 7),
         .matched_order_uid = 9,
         .trade_id = 11,
         .event_type = MatcherEventType::TRADE,
         .matched_order_completed = true},
        {.price = 51,
         .size = 1,
         .matched_order_id = id(4, 8),
         .trade_id = 12,
         .event_type = MatcherEventType::TRADE,
         .active_order_completed = true},
    });
    run(cmd);
    ASSERT_EQ(out.size(), 4U);
    EXPECT_EQ(out[0].session, 1U);
    EXPECT_EQ(out[1].session, 1U);
    EXPECT_EQ(out[2].session, 5U);
    EXPECT_EQ(out[3].session, 1U);
    const auto taker = at<wire::Fill>(1);
    EXPECT_EQ(taker.order_id, id(1, 100));
    EXPECT_EQ(taker.role, wire::kTaker);
    EXPECT_EQ(taker.side, wire::kBid);
    EXPECT_EQ(taker.price, 50);
    EXPECT_EQ(taker.size, 2);
    EXPECT_EQ(taker.trade_id, 11);
    EXPECT_EQ(taker.counter_order_id, id(5, 7));
    EXPECT_EQ(taker.done, 0);
    EXPECT_EQ(taker.symbol, 240);
    const auto maker = at<wire::Fill>(2);
    EXPECT_EQ(maker.order_id, id(5, 7));
    EXPECT_EQ(maker.role, wire::kMaker);
    EXPECT_EQ(maker.side, wire::kAsk);
    EXPECT_EQ(maker.done, 1);
    EXPECT_EQ(maker.counter_order_id, id(1, 100));
    EXPECT_EQ(at<wire::Fill>(3).done, 1);
}

TEST_F(RouterTest, ARejectAReduceAndARemovalEachSayWhyTheOrderIsDone) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = id(1, 1);
    cmd.action = OrderAction::ASK;
    cmd.symbol = 7;
    cmd.matcher_event = chain({
        {.size = 4,
         .matched_order_id = id(2, 3),
         .event_type = MatcherEventType::SELF_TRADE_CANCEL,
         .matched_order_completed = true},
        {.size = 6,
         .event_type = MatcherEventType::REJECT,
         .active_order_completed = true,
         .reason = core::RejectReason::FILL_CONDITION},
    });
    run(cmd);
    ASSERT_EQ(out.size(), 2U);
    const auto stp = at<wire::OrderDone>(0);
    EXPECT_EQ(out[0].session, 2U);
    EXPECT_EQ(stp.order_id, id(2, 3));
    EXPECT_EQ(stp.why, wire::Why::SELF_TRADE);
    EXPECT_EQ(stp.side, wire::kBid);
    EXPECT_EQ(stp.size, 4);
    const auto rejected = at<wire::OrderDone>(1);
    EXPECT_EQ(rejected.order_id, id(1, 1));
    EXPECT_EQ(rejected.why, wire::Why::NOT_PUT_IN);
    EXPECT_EQ(rejected.reason, 5);
    EXPECT_EQ(rejected.done, 1);
    EXPECT_EQ(rejected.side, wire::kAsk);

    cmd.command = OrderCommandType::REDUCE_ORDER;
    cmd.action = OrderAction::BID;
    cmd.matcher_event = chain({{.size = 2, .event_type = MatcherEventType::REDUCE}});
    run(cmd);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(at<wire::OrderDone>(0).why, wire::Why::CANCELLED);
    EXPECT_EQ(at<wire::OrderDone>(0).done, 0);
    EXPECT_EQ(at<wire::OrderDone>(0).side, wire::kBid);

    cmd.command = OrderCommandType::TIME_TICK;
    cmd.matcher_event = chain({
        {.size = 1,
         .matched_order_id = id(2, 4),
         .event_type = MatcherEventType::EXPIRED_BID,
         .matched_order_completed = true},
        {.size = 3,
         .matched_order_id = id(5, 5),
         .event_type = MatcherEventType::MASS_CANCEL_ASK,
         .matched_order_completed = true},
    });
    run(cmd);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(at<wire::OrderDone>(0).why, wire::Why::EXPIRED);
    EXPECT_EQ(at<wire::OrderDone>(0).side, wire::kBid);
    EXPECT_EQ(out[1].session, 5U);
    EXPECT_EQ(at<wire::OrderDone>(1).why, wire::Why::MASS_CANCEL);
    EXPECT_EQ(at<wire::OrderDone>(1).side, wire::kAsk);
}

TEST_F(RouterTest, AChangeTheBookDidNotMakeTellsOnlyItsSender) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::INCREASE_ORDER;
    cmd.order_id = id(2, 9);
    cmd.session_id = 1;
    cmd.client_seq = 4;
    cmd.action = OrderAction::ASK;
    cmd.symbol = 7;
    cmd.result_code = CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    cmd.matcher_event = chain({{.size = 1,
                                .event_type = MatcherEventType::REJECT,
                                .active_order_completed = true,
                                .reason = core::RejectReason::NOT_APPLIED}});
    run(cmd);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].session, 1U);
    EXPECT_EQ(at<wire::Ack>(0).result, -3002);

    cmd.command = OrderCommandType::REPLACE_ORDER;
    cmd.order_id = id(1, 9);
    cmd.result_code = CommandResultCode::SUCCESS;
    cmd.matcher_event = chain({{.size = 2,
                                .event_type = MatcherEventType::REJECT,
                                .reason = core::RejectReason::REPLACED}});
    run(cmd);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(at<wire::OrderDone>(1).order_id, id(1, 9));
    EXPECT_EQ(at<wire::OrderDone>(1).size, 2);
    EXPECT_EQ(at<wire::OrderDone>(1).done, 0) << "the order still rests";
}

TEST_F(RouterTest, AReleasedStopIsTheTakerOfWhatFollowsIt) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = id(1, 1);
    cmd.action = OrderAction::BID;
    cmd.symbol = 7;
    cmd.matcher_event = chain({
        {.price = 10,
         .size = 1,
         .matched_order_id = id(2, 1),
         .trade_id = 1,
         .event_type = MatcherEventType::TRADE},
        {.price = 10,
         .size = 5,
         .matched_order_id = id(5, 9),
         .event_type = MatcherEventType::STOP_ACTIVATED_ASK},
        {.price = 9,
         .size = 2,
         .matched_order_id = id(1, 2),
         .trade_id = 2,
         .event_type = MatcherEventType::TRADE},
    });
    run(cmd);
    ASSERT_EQ(out.size(), 5U);
    const auto triggered = at<wire::Triggered>(2);
    EXPECT_EQ(out[2].session, 5U);
    EXPECT_EQ(triggered.order_id, id(5, 9));
    EXPECT_EQ(triggered.side, wire::kAsk);
    const auto stop_fill = at<wire::Fill>(3);
    EXPECT_EQ(out[3].session, 5U);
    EXPECT_EQ(stop_fill.order_id, id(5, 9));
    EXPECT_EQ(stop_fill.role, wire::kTaker);
    EXPECT_EQ(stop_fill.side, wire::kAsk);
    const auto resting = at<wire::Fill>(4);
    EXPECT_EQ(out[4].session, 1U);
    EXPECT_EQ(resting.order_id, id(1, 2));
    EXPECT_EQ(resting.side, wire::kBid);
    EXPECT_EQ(resting.counter_order_id, id(5, 9));
}

TEST_F(RouterTest, ACancelOfTheWholeAccountNamesEachOrdersSymbol) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    cmd.symbol = 0;
    cmd.matcher_event = chain({
        {.size = 1,
         .matched_order_id = id(1, 1),
         .section = 240,
         .event_type = MatcherEventType::MASS_CANCEL_BID,
         .matched_order_completed = true},
        {.size = 2,
         .matched_order_id = id(1, 2),
         .section = 300,
         .event_type = MatcherEventType::MASS_CANCEL_ASK,
         .matched_order_completed = true},
    });
    run(cmd);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(at<wire::OrderDone>(0).symbol, 240);
    EXPECT_EQ(at<wire::OrderDone>(1).symbol, 300);
}

TEST_F(RouterTest, EveryMessageCarriesTheCommandsTimeAndItsOrdersAccount) {
    core::CoreSymbolSpecification spot{};
    spot.symbol_id = 240;
    spot.quote_currency = 3;
    spot.taker_fee = 7;
    spot.maker_fee = -2;
    core::CoreSymbolSpecification futures = spot;
    futures.symbol_id = 241;
    futures.type = core::SymbolType::FUTURES_CONTRACT;
    FeeTable fees;
    fees.set(spot);
    fees.set(futures);
    dispatch.set_fees(fees);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = id(1, 100);
    cmd.session_id = 1;
    cmd.client_seq = 3;
    cmd.uid = 1001;
    cmd.timestamp = 123'456'789;
    cmd.action = OrderAction::BID;
    cmd.symbol = 240;
    cmd.result_code = CommandResultCode::SUCCESS;
    cmd.matcher_event = chain({{.price = 50,
                                .size = 2,
                                .matched_order_id = id(5, 7),
                                .matched_order_uid = 1005,
                                .trade_id = 11,
                                .event_type = MatcherEventType::TRADE,
                                .matched_order_completed = true}});
    run(cmd);
    ASSERT_EQ(out.size(), 3U);
    EXPECT_EQ(at<wire::Ack>(0).time, 123'456'789);
    EXPECT_EQ(at<wire::Ack>(0).account, 1001);
    const auto taker = at<wire::Fill>(1);
    EXPECT_EQ(taker.time, 123'456'789);
    EXPECT_EQ(taker.account, 1001);
    EXPECT_EQ(taker.flags & wire::kFeeKnown, wire::kFeeKnown);
    EXPECT_EQ(taker.fee, 14);
    EXPECT_EQ(taker.fee_currency, 3);
    const auto maker = at<wire::Fill>(2);
    EXPECT_EQ(maker.account, 1005);
    EXPECT_EQ(maker.fee, -4) << "a maker's fee may be a rebate";
    EXPECT_EQ(account_of(out[2]), 1005);

    for (const std::int32_t symbol : {241, 242}) {
        cmd.symbol = symbol;
        run(cmd);
        ASSERT_EQ(out.size(), 3U);
        EXPECT_EQ(at<wire::Fill>(1).flags & wire::kFeeKnown, 0) << symbol;
        EXPECT_EQ(at<wire::Fill>(1).fee, 0) << symbol;
    }

    cmd.symbol = 240;
    cmd.matcher_event = chain({
        {.price = 10,
         .size = 5,
         .matched_order_id = id(2, 9),
         .matched_order_uid = 1002,
         .event_type = MatcherEventType::STOP_ACTIVATED_ASK},
        {.price = 9,
         .size = 2,
         .matched_order_id = id(5, 2),
         .matched_order_uid = 1005,
         .trade_id = 2,
         .event_type = MatcherEventType::TRADE},
    });
    run(cmd);
    ASSERT_EQ(out.size(), 4U);
    EXPECT_EQ(at<wire::Triggered>(1).account, 1002);
    EXPECT_EQ(at<wire::Triggered>(1).time, 123'456'789);
    EXPECT_EQ(at<wire::Fill>(2).account, 1002);
    EXPECT_EQ(at<wire::Fill>(2).order_id, id(2, 9));
    EXPECT_EQ(at<wire::Fill>(3).account, 1005);
    EXPECT_EQ(account_of(out[0]), 1001);

    cmd.matcher_event = chain({{.size = 6,
                                .event_type = MatcherEventType::REJECT,
                                .active_order_completed = true,
                                .reason = core::RejectReason::FILL_CONDITION}});
    run(cmd);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(at<wire::OrderDone>(1).account, 1001);
    EXPECT_EQ(at<wire::OrderDone>(1).time, 123'456'789);

    cmd.command = OrderCommandType::TIME_TICK;
    cmd.session_id = 0;
    cmd.uid = 0;
    cmd.matcher_event = chain({{.size = 1,
                                .matched_order_id = id(2, 4),
                                .matched_order_uid = 1002,
                                .event_type = MatcherEventType::EXPIRED_BID,
                                .matched_order_completed = true},
                               {.size = 1,
                                .matched_order_id = id(5, 5),
                                .matched_order_uid = 1005,
                                .event_type = MatcherEventType::MASS_CANCEL_ASK,
                                .matched_order_completed = true},
                               {.size = 1,
                                .matched_order_id = id(1, 6),
                                .matched_order_uid = 1001,
                                .event_type = MatcherEventType::SELF_TRADE_CANCEL,
                                .matched_order_completed = true}});
    run(cmd);
    ASSERT_EQ(out.size(), 3U);
    EXPECT_EQ(at<wire::OrderDone>(0).account, 1002);
    EXPECT_EQ(at<wire::OrderDone>(1).account, 1005);
    EXPECT_EQ(at<wire::OrderDone>(2).account, 1001);
}

TEST_F(RouterTest, AStandbyReadsAFeeFromItsBooksAsTheSymbolAppears) {
    core::CoreSymbolSpecification spot{};
    spot.symbol_id = 240;
    spot.quote_currency = 3;
    spot.taker_fee = 7;
    int asked = 0;
    dispatch.set_spec_source([&](std::int32_t symbol) -> const core::CoreSymbolSpecification* {
        ++asked;
        return symbol == 240 ? &spot : nullptr;
    });
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = id(1, 1);
    cmd.session_id = 1;
    cmd.client_seq = 1;
    cmd.action = OrderAction::BID;
    cmd.symbol = 240;
    for (int i = 0; i < 2; ++i) {
        cmd.matcher_event = chain({{.price = 50,
                                    .size = 2,
                                    .matched_order_id = id(5, 7),
                                    .trade_id = 11,
                                    .event_type = MatcherEventType::TRADE}});
        run(cmd);
        ASSERT_EQ(out.size(), 3U);
        EXPECT_EQ(at<wire::Fill>(1).fee, 14);
    }
    EXPECT_EQ(asked, 1) << "kept once read";
    EXPECT_EQ(dispatch.fees().size(), 1U);
}

TEST(Dispatch, ADropCopyIsSentACopyOfEachMessageOfItsAccountsOrders) {
    std::vector<SessionConfig> sessions = sessions_of({1, 2});
    sessions.push_back(SessionConfig{.id = 8, .account = 1001, .role = SessionRole::DROP_COPY});
    sessions.push_back(SessionConfig{.id = 9, .account = 0, .role = SessionRole::DROP_COPY});
    Dispatch dispatch{sessions, 0, 0};
    EXPECT_TRUE(dispatch.is_drop_copy(8));
    EXPECT_FALSE(dispatch.is_drop_copy(1));
    core::MatcherEventPool pool{8};
    const core::EventRef trade = pool.acquire();
    pool[trade] = core::MatcherTradeEvent{.price = 50,
                                          .size = 2,
                                          .matched_order_id = wire::order_id_of(2, 7),
                                          .matched_order_uid = 1002,
                                          .trade_id = 11,
                                          .event_type = MatcherEventType::TRADE};
    pool[trade].next = core::kNoEvent;
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = wire::order_id_of(1, 100);
    cmd.session_id = 1;
    cmd.client_seq = 3;
    cmd.uid = 1001;
    cmd.action = OrderAction::BID;
    cmd.symbol = 240;
    cmd.matcher_event = trade;
    std::vector<std::pair<std::uint32_t, std::uint16_t>> sent;
    dispatch.dispatch(cmd, core::EventPoolView{pool}, [&](const Answer& a) {
        sent.emplace_back(a.session, wire::header_of(a.frame.data()).type);
    });
    const auto ack = static_cast<std::uint16_t>(wire::Type::ACK);
    const auto fill = static_cast<std::uint16_t>(wire::Type::FILL);
    const std::vector<std::pair<std::uint32_t, std::uint16_t>> expected{
        {1, ack}, {8, ack}, {9, ack}, {1, fill}, {8, fill}, {9, fill}, {2, fill}, {9, fill}};
    EXPECT_EQ(sent, expected);

    cmd.session_id = 3;
    cmd.order_id = wire::order_id_of(3, 1);
    sent.clear();
    dispatch.dispatch(cmd, core::EventPoolView{pool}, [&](const Answer& a) {
        sent.emplace_back(a.session, wire::header_of(a.frame.data()).type);
    });
    const std::vector<std::pair<std::uint32_t, std::uint16_t>> unserved{
        {8, ack}, {9, ack}, {8, fill}, {9, fill}, {2, fill}, {9, fill}};
    EXPECT_EQ(sent, unserved);

    cmd.session_id = 0;
    cmd.client_seq = 0;
    cmd.matcher_event = core::kNoEvent;
    sent.clear();
    dispatch.dispatch(cmd, core::EventPoolView{pool}, [&](const Answer& a) {
        sent.emplace_back(a.session, wire::header_of(a.frame.data()).type);
    });
    EXPECT_TRUE(sent.empty());
}

TEST(Dispatch, ASessionOwnsOnlyTheMessagesOfItsAccount) {
    std::vector<SessionConfig> sessions = sessions_of({1});
    sessions.push_back(SessionConfig{.id = 8, .account = 1001, .role = SessionRole::DROP_COPY});
    sessions.push_back(SessionConfig{.id = 9, .account = 0, .role = SessionRole::DROP_COPY});
    Dispatch dispatch{sessions, 0, 0};
    const auto ack_of = [](std::int64_t account) {
        Answer answer;
        const wire::Ack ack{.account = account};
        answer.length = static_cast<std::uint32_t>(wire::put(answer.frame.data(), ack));
        return answer;
    };
    Answer done;
    done.length = static_cast<std::uint32_t>(wire::put(done.frame.data(), wire::RequestDone{}));

    EXPECT_TRUE(dispatch.owns(1, ack_of(1001)));
    EXPECT_FALSE(dispatch.owns(1, ack_of(1002))) << "another account's message";
    EXPECT_TRUE(dispatch.owns(1, done)) << "a message that names no account";
    EXPECT_TRUE(dispatch.owns(8, ack_of(1001)));
    EXPECT_FALSE(dispatch.owns(8, ack_of(1002)));
    EXPECT_TRUE(dispatch.owns(9, ack_of(1002)));
    EXPECT_FALSE(dispatch.owns(3, ack_of(1003))) << "a session not configured owns nothing";

    dispatch.add_sessions(
        {SessionConfig{.id = 3, .account = 1003}, SessionConfig{.id = 1, .account = 2000}});
    EXPECT_TRUE(dispatch.owns(3, ack_of(1003)));
    EXPECT_TRUE(dispatch.owns(1, ack_of(1001)));
    EXPECT_FALSE(dispatch.owns(1, ack_of(2000)));
}

TEST(Dispatch, AHistoryPassesOverWhatItsCallerTurnsDown) {
    History history{8, 8};
    const auto ack_of = [](std::int64_t account) {
        Answer answer;
        answer.session = 1;
        const wire::Ack ack{.account = account};
        answer.length = static_cast<std::uint32_t>(wire::put(answer.frame.data(), ack));
        return answer;
    };
    history.record(ack_of(101), 10, false);
    history.record(ack_of(999), 20, false);
    history.record(ack_of(101), 15, false);
    std::int64_t newest = 0;
    std::vector<std::int64_t> given;
    const std::size_t sent = history.since(1, 0, newest, [&given](const Answer& held) {
        if (account_of(held) != 101) {
            return false;
        }
        given.push_back(account_of(held));
        return true;
    });
    EXPECT_EQ(sent, 2U);
    EXPECT_EQ(given, (std::vector<std::int64_t>{101, 101}));
    EXPECT_EQ(newest, 15) << "the newest of those given, not of one passed over";
    newest = 0;
    EXPECT_EQ(history.since(1, 0, newest, [](const Answer&) {}), 3U);
    EXPECT_EQ(newest, 20);
}

TEST(Dispatch, TheHistoryKeepsAJournaledCommandsMessagesByItsTime) {
    std::vector<SessionConfig> sessions = sessions_of({1, 2});
    sessions.push_back(SessionConfig{.id = 9, .account = 0, .role = SessionRole::DROP_COPY});
    Dispatch dispatch{sessions, 3, 5};
    core::MatcherEventPool pool{8};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ORDER;
    cmd.session_id = 1;
    cmd.client_seq = 1;
    cmd.result_code = CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    const auto ignore = [](const Answer&) {};
    for (std::int64_t time : {100, 300, 200, 400}) {
        cmd.timestamp = time;
        cmd.order_id = wire::order_id_of(1, time);
        dispatch.dispatch(cmd, core::EventPoolView{pool}, ignore);
    }
    cmd.command = OrderCommandType::NOP;
    cmd.timestamp = 500;
    dispatch.dispatch(cmd, core::EventPoolView{pool}, ignore);
    EXPECT_EQ(dispatch.history().held(1), 3U) << "the oldest went out of the ring";
    EXPECT_EQ(dispatch.history().held(2), 0U);
    EXPECT_EQ(dispatch.history().held(9), 4U) << "a drop copy's ring is its own size";
    EXPECT_EQ(dispatch.history().held(), 7U);

    std::vector<std::int64_t> ids;
    std::int64_t newest = 0;
    const auto collect = [&](const Answer& a) {
        ids.push_back(wire::client_order_id_of(
            wire::as<wire::Ack>(std::span<const std::byte>{a.frame.data(), a.length})->order_id));
    };
    EXPECT_EQ(dispatch.history().since(1, 250, newest, collect), 2U);
    EXPECT_EQ(ids, (std::vector<std::int64_t>{300, 400}));
    EXPECT_EQ(newest, 400);
    ids.clear();
    newest = 0;
    EXPECT_EQ(dispatch.history().since(1, 0, newest, collect), 3U);
    EXPECT_EQ(ids, (std::vector<std::int64_t>{300, 200, 400})) << "in the order sent";
    newest = 0;
    EXPECT_EQ(dispatch.history().since(2, 0, newest, collect), 0U);
    EXPECT_EQ(newest, 0);

    test::TempFolder folder{"history"};
    const std::string file = (folder.path() / "gateway.history").string();
    ASSERT_TRUE(dispatch.history().save(file, 2, 7));
    History again{3, 5};
    EXPECT_FALSE(again.load(file, 2, 8)) << "another snapshot's";
    EXPECT_FALSE(again.load(file, 1, 7)) << "another epoch's";
    EXPECT_FALSE(again.load((folder.path() / "none").string(), 2, 7));
    ASSERT_TRUE(again.load(file, 2, 7));
    EXPECT_EQ(again.held(1), 3U);
    EXPECT_EQ(again.held(9), 4U);
    ids.clear();
    newest = 0;
    EXPECT_EQ(again.since(1, 0, newest, collect), 3U);
    EXPECT_EQ(ids, (std::vector<std::int64_t>{300, 200, 400}));
    EXPECT_EQ(newest, 400);
    std::filesystem::resize_file(file, std::filesystem::file_size(file) - 1);
    History torn{3, 5};
    EXPECT_FALSE(torn.load(file, 2, 7));
    EXPECT_EQ(torn.held(), 0U);
}

TEST(Dispatch, AFundsMovementIsToldTheAccountsSessionsAndDropCopiesAndKept) {
    std::vector<SessionConfig> sessions = sessions_of({1, 2});
    sessions.push_back(SessionConfig{.id = 3, .account = 1001});
    sessions.push_back(SessionConfig{.id = 8, .account = 1001, .role = SessionRole::DROP_COPY});
    sessions.push_back(SessionConfig{.id = 9, .account = 0, .role = SessionRole::DROP_COPY});
    sessions.push_back(SessionConfig{.id = 10, .account = 1002, .role = SessionRole::DROP_COPY});
    Dispatch dispatch{sessions, 4, 4};
    core::MatcherEventPool pool{8};

    OrderCommand cmd{};
    cmd.command = OrderCommandType::WITHDRAW_HOLD;
    cmd.uid = 1001;
    cmd.symbol = 15;
    cmd.order_id = 7;
    cmd.price = 300;
    cmd.size = 700;
    cmd.reserve_bid_price = 300;
    cmd.timestamp = 50;
    cmd.result_code = CommandResultCode::SUCCESS;
    std::vector<Answer> out;
    const auto collect = [&](const Answer& a) { out.push_back(a); };
    dispatch.dispatch(cmd, core::EventPoolView{pool}, collect);
    std::vector<std::uint32_t> to;
    for (const Answer& a : out) {
        to.push_back(a.session);
        EXPECT_EQ(wire::header_of(a.frame.data()).type,
                  static_cast<std::uint16_t>(wire::Type::FUNDS_MOVEMENT));
    }
    EXPECT_EQ(to, (std::vector<std::uint32_t>{1, 3, 8, 9}));
    ASSERT_FALSE(out.empty());
    const auto told = wire::as<wire::FundsMovement>(
        std::span<const std::byte>{out[0].frame.data(), out[0].length});
    ASSERT_TRUE(told.has_value());
    EXPECT_EQ(told->kind, wire::FundsKind::WITHDRAWAL_HELD);
    EXPECT_EQ(told->currency, 15);
    EXPECT_EQ(told->transaction, 7);
    EXPECT_EQ(told->amount, 300);
    EXPECT_EQ(told->balance, 700);
    EXPECT_EQ(told->held, 300);
    EXPECT_EQ(told->time, 50);
    EXPECT_EQ(told->account, 1001);
    EXPECT_EQ(dispatch.history().held(1), 1U);
    EXPECT_EQ(dispatch.history().held(3), 1U);
    EXPECT_EQ(dispatch.history().held(8), 1U);
    EXPECT_EQ(dispatch.history().held(9), 1U);
    EXPECT_EQ(dispatch.history().held(2), 0U);
    EXPECT_EQ(dispatch.history().held(10), 0U);

    out.clear();
    cmd.result_code = CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF;
    dispatch.dispatch(cmd, core::EventPoolView{pool}, collect);
    EXPECT_TRUE(out.empty());

    out.clear();
    cmd.result_code = CommandResultCode::SUCCESS;
    cmd.command = OrderCommandType::WITHDRAW_SETTLE;
    cmd.uid = 1005;
    dispatch.dispatch(cmd, core::EventPoolView{pool}, collect);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].session, 9U);
    EXPECT_EQ(wire::as<wire::FundsMovement>(
                  std::span<const std::byte>{out[0].frame.data(), out[0].length})
                  ->kind,
              wire::FundsKind::WITHDRAWAL_SETTLED);
}

TEST(Dispatch, OnlyADepositOrAWithdrawalThatSucceededIsAFundsMovement) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = 1001;
    cmd.symbol = 15;
    cmd.order_id = 4;
    cmd.price = -20;
    cmd.size = 980;
    cmd.result_code = CommandResultCode::SUCCESS;
    cmd.order_type =
        static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
    const auto deposit = funds_movement_of(cmd);
    ASSERT_TRUE(deposit.has_value());
    EXPECT_EQ(deposit->kind, wire::FundsKind::DEPOSIT);
    EXPECT_EQ(deposit->amount, -20) << "a negative adjustment takes money off";
    EXPECT_EQ(deposit->transaction, 4);
    EXPECT_EQ(deposit->balance, 980);

    cmd.order_type =
        static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::SUSPEND));
    EXPECT_FALSE(funds_movement_of(cmd).has_value()) << "a suspend's adjustment";
    cmd.order_type =
        static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::INSURANCE));
    EXPECT_FALSE(funds_movement_of(cmd).has_value()) << "the fund is no account's";

    cmd.command = OrderCommandType::WITHDRAW_CANCEL;
    EXPECT_EQ(funds_movement_of(cmd).value_or(wire::FundsMovement{}).kind,
              wire::FundsKind::WITHDRAWAL_CANCELLED);
    cmd.result_code = CommandResultCode::USER_MGMT_UNKNOWN_WITHDRAWAL;
    EXPECT_FALSE(funds_movement_of(cmd).has_value());
    cmd.result_code = CommandResultCode::SUCCESS;
    cmd.command = OrderCommandType::PLACE_ORDER;
    EXPECT_FALSE(funds_movement_of(cmd).has_value());
}

Answer numbered(std::uint32_t n) {
    Answer a;
    a.session = n;
    return a;
}

TEST(OutBuffer, AReaderThatNeverQuiteDrainsKeepsItBounded) {
    // Byte i of the stream is i % 251, so the unsent bytes show whether they are the right ones.
    OutBuffer out;
    std::array<std::byte, 80> frame{};
    std::size_t written = 0;
    std::size_t most = 0;
    for (int round = 0; round < 20'000; ++round) {
        for (int i = 0; i < 16; ++i) {
            for (std::byte& b : frame) {
                b = static_cast<std::byte>(written++ % 251);
            }
            out.append(frame.data(), frame.size());
        }
        const std::size_t backlog = 512 * 1024;
        if (out.unsent_bytes() > backlog) {
            out.sent(out.unsent_bytes() - backlog);
        }
        most = std::max(most, out.held_bytes());
    }
    EXPECT_LE(most, 4U * 512 * 1024) << "what was sent is still held";
    const std::span<const std::byte> unsent = out.unsent();
    ASSERT_EQ(unsent.size(), 512U * 1024);
    for (std::size_t i = 0; i < unsent.size(); i += 4'099) {
        ASSERT_EQ(unsent[i], static_cast<std::byte>((written - unsent.size() + i) % 251)) << i;
    }

    out.sent(out.unsent_bytes());
    EXPECT_TRUE(out.empty());
    EXPECT_LE(out.held_bytes(), OutBuffer::kKeepBytes);
    const std::array<std::byte, 3> bytes{std::byte{1}, std::byte{2}, std::byte{3}};
    out.append(bytes.data(), bytes.size());
    out.sent(1);
    ASSERT_EQ(out.unsent().size(), 2U);
    EXPECT_EQ(out.unsent()[0], std::byte{2});
}

TEST(AnswerQueue, KeepsTheOrderThroughTheRingAndWhatWentAside) {
    AnswerQueue queue{4};
    std::vector<Answer> out;
    EXPECT_TRUE(queue.empty());
    for (std::uint32_t i = 0; i < 10; ++i) {
        queue.push(numbered(i));
    }
    EXPECT_FALSE(queue.empty());
    EXPECT_EQ(queue.spilled(), 6U);
    EXPECT_EQ(queue.take(out, 2), 2U);
    for (std::uint32_t i = 10; i < 12; ++i) {
        queue.push(numbered(i));
    }
    while (queue.take(out, 3) > 0) {
    }
    ASSERT_EQ(out.size(), 12U);
    for (std::uint32_t i = 0; i < 12; ++i) {
        EXPECT_EQ(out[i].session, i);
    }
    EXPECT_TRUE(queue.empty());
    queue.push(numbered(12));
    EXPECT_EQ(queue.spilled(), 8U);
}

TEST(AnswerQueue, AsideCountsWhatWaitsBehindTheRing) {
    AnswerQueue queue{4};
    std::vector<Answer> out;
    EXPECT_EQ(queue.aside(), 0U);
    for (std::uint32_t i = 0; i < 4; ++i) {
        queue.push(numbered(i));
    }
    EXPECT_EQ(queue.aside(), 0U) << "the ring holds four: nothing is aside yet";
    queue.push(numbered(4));
    EXPECT_EQ(queue.aside(), 1U) << "the first answer aside, which begins the spill, is counted";
    for (std::uint32_t i = 5; i < 10; ++i) {
        queue.push(numbered(i));
    }
    EXPECT_EQ(queue.aside(), 6U);
    EXPECT_EQ(queue.take(out, 2), 2U);
    EXPECT_EQ(queue.aside(), 6U);
    queue.push(numbered(10));
    EXPECT_EQ(queue.aside(), 7U);
    while (queue.take(out, 100) > 0) {
    }
    EXPECT_EQ(queue.aside(), 0U);
    ASSERT_EQ(out.size(), 11U);
    for (std::uint32_t i = 0; i < 11; ++i) {
        EXPECT_EQ(out[i].session, i);
    }
    EXPECT_EQ(queue.spilled(), 7U) << "spilled counts every answer ever aside; aside, those now";
}

TEST(AnswerQueue, ATakeHandsOutWhatIsAsideNoMoreThanItsMostAtATime) {
    AnswerQueue queue{4};
    std::vector<Answer> out;
    for (std::uint32_t i = 0; i < 24; ++i) {
        queue.push(numbered(i));
    }
    ASSERT_EQ(queue.aside(), 20U);
    ASSERT_EQ(queue.spilled(), 20U);

    EXPECT_EQ(queue.take(out, 5), 5U);
    EXPECT_EQ(queue.aside(), 19U) << "four from the ring, one from aside";
    EXPECT_EQ(queue.take(out, 5), 5U);
    EXPECT_EQ(queue.aside(), 14U);
    for (std::uint32_t i = 24; i < 27; ++i) {
        queue.push(numbered(i));
    }
    EXPECT_EQ(queue.aside(), 17U);
    EXPECT_EQ(queue.spilled(), 23U);
    std::size_t takes = 2;
    while (!queue.empty()) {
        const std::size_t before = queue.aside();
        const std::size_t got = queue.take(out, 5);
        ASSERT_LE(got, 5U) << "a take gave more than its most";
        EXPECT_EQ(queue.aside(), before - got) << "aside falls by what each take hands out";
        ASSERT_LT(++takes, 20U) << "the queue never emptied";
    }
    EXPECT_EQ(queue.aside(), 0U);
    ASSERT_EQ(out.size(), 27U);
    for (std::uint32_t i = 0; i < 27; ++i) {
        EXPECT_EQ(out[i].session, i) << "out of order at " << i;
    }

    for (std::uint32_t i = 27; i < 31; ++i) {
        queue.push(numbered(i));
    }
    EXPECT_EQ(queue.spilled(), 23U);
    EXPECT_EQ(queue.aside(), 0U);
    out.clear();
    EXPECT_EQ(queue.take(out, 100), 4U);
    ASSERT_EQ(out.size(), 4U);
    EXPECT_EQ(out.front().session, 27U);
    EXPECT_EQ(out.back().session, 30U);
}

TEST(AnswerQueue, ATakeOfNoneLeavesWhatIsAside) {
    AnswerQueue queue{2};
    std::vector<Answer> out;
    for (std::uint32_t i = 0; i < 6; ++i) {
        queue.push(numbered(i));
    }
    EXPECT_EQ(queue.take(out, 0), 0U);
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(queue.aside(), 4U);
    EXPECT_FALSE(queue.empty());
    while (queue.take(out, 1) > 0) {
    }
    ASSERT_EQ(out.size(), 6U);
    for (std::uint32_t i = 0; i < 6; ++i) {
        EXPECT_EQ(out[i].session, i);
    }
}

TEST(AnswerQueue, AProducerAndAConsumerOnTwoThreadsKeepTheOrder) {
    AnswerQueue queue{64};
    constexpr std::uint32_t kCount = 200'000;
    std::thread producer{[&queue] {
        for (std::uint32_t i = 0; i < kCount; ++i) {
            queue.push(numbered(i));
        }
    }};
    std::vector<Answer> out;
    std::uint32_t expected = 0;
    bool ordered = true;
    while (expected < kCount) {
        out.clear();
        queue.take(out, 100);
        for (const Answer& a : out) {
            ordered = ordered && a.session == expected;
            ++expected;
        }
    }
    producer.join();
    EXPECT_TRUE(ordered);
    EXPECT_TRUE(queue.empty());
}

TEST(AnswerQueue, AConsumerAsleepIsWokenByThePush) {
    AnswerQueue queue{8};
    ASSERT_GE(queue.wake_fd(), 0);
    ASSERT_TRUE(queue.sleep());
    pollfd p{.fd = queue.wake_fd(), .events = POLLIN, .revents = 0};
    EXPECT_EQ(::poll(&p, 1, 0), 0);
    queue.push(numbered(1));
    EXPECT_EQ(::poll(&p, 1, 1'000), 1);
    queue.drain_wake();
    queue.awake();
    EXPECT_EQ(::poll(&p, 1, 0), 0);
    EXPECT_FALSE(queue.sleep());
}

} // namespace
} // namespace oeme::gateway
