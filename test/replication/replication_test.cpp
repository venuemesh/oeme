// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/node/standby.hpp"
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
#include <thread>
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

std::vector<std::byte> message(ReplicationMessage type,
                               std::int64_t sequence,
                               std::size_t payload,
                               std::byte fill) {
    std::vector<std::byte> out(kReplicationHeaderBytes + payload, fill);
    encode_replication_header(ReplicationHeader{.type = type,
                                                .sequence = sequence,
                                                .epoch = 7,
                                                .payload = static_cast<std::uint32_t>(payload)},
                              out.data());
    return out;
}

TEST(ReplicationWire, AHeaderComesBackAsItWasWritten) {
    const ReplicationHeader header{
        .type = ReplicationMessage::ACK, .sequence = -1, .epoch = 3, .payload = 0};
    std::array<std::byte, kReplicationHeaderBytes> bytes{};
    encode_replication_header(header, bytes.data());
    const std::optional<ReplicationHeader> back = decode_replication_header(bytes);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(*back, header);
}

TEST(ReplicationWire, AGreetingCarriesTheFingerprintLowByteFirstAndNothingElse) {
    // The HELLO's payload is the eight bytes of the fingerprint.
    const std::array<std::byte, kHelloPayloadBytes> bytes = hello_payload(0x0102030405060708ULL);
    EXPECT_EQ(bytes[0], std::byte{0x08});
    EXPECT_EQ(bytes[7], std::byte{0x01});
    EXPECT_EQ(hello_fingerprint(bytes), 0x0102030405060708ULL);
    EXPECT_FALSE(hello_fingerprint({}).has_value());
    const std::array<std::byte, kHelloPayloadBytes + 1> longer{};
    EXPECT_FALSE(hello_fingerprint(longer).has_value());
}

TEST(ReplicationWire, AHeaderWithAnyByteChangedIsRefused) {
    const ReplicationHeader header{
        .type = ReplicationMessage::FRAME, .sequence = 123'456, .epoch = 0, .payload = 99};
    std::array<std::byte, kReplicationHeaderBytes> bytes{};
    encode_replication_header(header, bytes.data());
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        std::array<std::byte, kReplicationHeaderBytes> damaged = bytes;
        damaged[i] ^= std::byte{0x10};
        EXPECT_FALSE(decode_replication_header(damaged).has_value()) << "byte " << i;
    }
}

TEST(ReplicationWire, MessagesComeOutWholeHoweverTheStreamIsCut) {
    std::vector<std::byte> stream;
    for (std::int64_t i = 0; i < 5; ++i) {
        const std::vector<std::byte> one =
            message(ReplicationMessage::FRAME, i, static_cast<std::size_t>(i * 37),
                    static_cast<std::byte>(i));
        stream.insert(stream.end(), one.begin(), one.end());
    }
    for (const std::size_t piece :
         {std::size_t{1}, std::size_t{7}, std::size_t{32}, std::size_t{1000}}) {
        MessageAssembler assembler;
        std::vector<std::int64_t> seen;
        for (std::size_t at = 0; at < stream.size(); at += piece) {
            assembler.feed(std::span{stream}.subspan(at, std::min(piece, stream.size() - at)));
            ReplicationHeader header;
            std::span<const std::byte> payload;
            while (assembler.next(header, payload) == MessageAssembler::Next::MESSAGE) {
                ASSERT_EQ(payload.size(), static_cast<std::size_t>(header.sequence * 37));
                for (const std::byte b : payload) {
                    ASSERT_EQ(b, static_cast<std::byte>(header.sequence));
                }
                seen.push_back(header.sequence);
            }
        }
        EXPECT_EQ(seen, (std::vector<std::int64_t>{0, 1, 2, 3, 4})) << "pieces of " << piece;
        EXPECT_EQ(assembler.buffered(), 0U);
    }
}

TEST(ReplicationWire, ADamagedHeaderEndsTheStream) {
    std::vector<std::byte> stream = message(ReplicationMessage::ACK, 5, 0, std::byte{0});
    stream[9] ^= std::byte{1};
    MessageAssembler assembler;
    assembler.feed(stream);
    ReplicationHeader header;
    std::span<const std::byte> payload;
    EXPECT_EQ(assembler.next(header, payload), MessageAssembler::Next::DAMAGED);
}

TEST(ReplicationWire, AJournalFrameIsIntactOnlyWithItsChecksums) {
    JournalWriter writer{JournalWriter::Config{}};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ADD_USER;
    cmd.uid = 42;
    writer.append(cmd, 0);
    const std::span<const std::byte> block = writer.take_block();
    const std::vector<std::byte> frame{block.begin(), block.end()};
    ASSERT_FALSE(frame.empty());
    EXPECT_TRUE(journal_frame_intact(frame));
    for (std::size_t i = 0; i < frame.size(); ++i) {
        std::vector<std::byte> damaged = frame;
        damaged[i] ^= std::byte{0x01};
        EXPECT_FALSE(journal_frame_intact(damaged)) << "byte " << i;
    }
    EXPECT_FALSE(journal_frame_intact(std::span{frame}.first(frame.size() - 1)));
}

TEST(ReplicationHeader, AnotherVersionIsRefused) {
    EXPECT_EQ(kReplicationVersion, 1U);
    EXPECT_EQ(kJournalVersion, 1U);
    const ReplicationHeader header{
        .type = ReplicationMessage::HELLO, .sequence = 0, .epoch = 1, .payload = 8};
    std::array<std::byte, kReplicationHeaderBytes> bytes{};
    encode_replication_header(header, bytes.data());
    EXPECT_EQ(bytes[0], std::byte{1}) << "the low byte of the tag, little-endian";
    const auto as_version = [&bytes](std::uint8_t version) {
        std::array<std::byte, kReplicationHeaderBytes> other = bytes;
        other[0] = std::byte{version};
        const std::uint32_t crc = crc32(std::span<const std::byte>{other}.first(28));
        for (std::size_t i = 0; i < 4; ++i) {
            other[28 + i] = static_cast<std::byte>((crc >> (8 * i)) & 0xFFU);
        }
        return other;
    };
    EXPECT_EQ(decode_replication_header(as_version(1)), header) << "the checksum is rebuilt right";
    EXPECT_FALSE(decode_replication_header(as_version(0)).has_value());
    EXPECT_FALSE(decode_replication_header(as_version(2)).has_value());

    JournalWriter writer{JournalWriter::Config{}};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ADD_USER;
    cmd.uid = 42;
    writer.append(cmd, 0);
    const std::span<const std::byte> block = writer.take_block();
    std::vector<std::byte> frame{block.begin(), block.end()};
    ASSERT_TRUE(journal_frame_intact(frame));
    frame[3] = std::byte{2};
    const std::uint32_t crc = crc32(std::span<const std::byte>{frame}.first(kFrameHeaderBytes - 4));
    for (std::size_t i = 0; i < 4; ++i) {
        frame[12 + i] = static_cast<std::byte>((crc >> (24 - 8 * i)) & 0xFFU);
    }
    EXPECT_FALSE(journal_frame_intact(frame));
}

TEST(RetainedMessages, KeepsWhatIsNotAcknowledgedAndWrapsRoundTheRing) {
    RetainedMessages retained{100, 4};
    const auto put = [&retained](std::size_t size, std::int64_t sequence) {
        std::byte* at = retained.reserve(size);
        if (at == nullptr) {
            return false;
        }
        std::memset(at, static_cast<int>(sequence), size);
        retained.commit(size, sequence);
        return true;
    };
    ASSERT_TRUE(put(40, 1));
    ASSERT_TRUE(put(40, 2));
    EXPECT_FALSE(put(40, 3)) << "20 bytes left";
    retained.release(1);
    EXPECT_EQ(retained.released_to(), 1);
    ASSERT_TRUE(put(40, 3));
    EXPECT_EQ(retained.bytes_held(), 100U);
    EXPECT_FALSE(put(1, 4));

    std::vector<std::int64_t> after_one;
    static_cast<void>(
        retained.each_after(1, [&](std::span<const std::byte> bytes, std::int64_t sequence) {
            EXPECT_EQ(bytes.size(), 40U);
            EXPECT_EQ(bytes.front(), static_cast<std::byte>(sequence));
            after_one.push_back(sequence);
            return true;
        }));
    EXPECT_EQ(after_one, (std::vector<std::int64_t>{2, 3}));

    retained.release(3);
    EXPECT_EQ(retained.count(), 0U);
    EXPECT_EQ(retained.bytes_held(), 0U);
    EXPECT_TRUE(put(100, 4));
}

TEST(RetainedMessages, RefusesMoreMessagesThanItHasEntriesFor) {
    RetainedMessages retained{1'000, 2};
    for (std::int64_t s = 0; s < 2; ++s) {
        ASSERT_NE(retained.reserve(10), nullptr);
        retained.commit(10, s);
    }
    EXPECT_EQ(retained.reserve(10), nullptr);
    retained.release(0);
    EXPECT_NE(retained.reserve(10), nullptr);
}

class Replication : public ::testing::TestWithParam<std::tuple<std::int32_t, std::int32_t>> {
protected:
    [[nodiscard]] Shape shape() const {
        return Shape{std::get<0>(GetParam()), std::get<1>(GetParam())};
    }
};

INSTANTIATE_TEST_SUITE_P(Shapes,
                         Replication,
                         ::testing::Values(std::tuple{1, 1}, std::tuple{2, 4}, std::tuple{1, 4}));

TEST_P(Replication, TheStandbyEndsInThePrimarysStateAndAProbeAgrees) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    auto standby_core = make_standby_core(shape());
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(1, 3'000, 1'000))));

    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value()) << "no answer to the probe";
    EXPECT_TRUE(*agreed);

    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(2, 3'000, 100'000))));
    primary->stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    standby.stop();
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();

    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
    EXPECT_EQ(standby.counters().probes_matched, 1U);
    EXPECT_EQ(standby.counters().probes_mismatched, 0U);
    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        ASSERT_NE(standby_core->profile(uid), nullptr);
        EXPECT_EQ(standby_core->profile(uid)->state_hash(), primary->profile(uid)->state_hash())
            << uid;
    }
}

TEST_P(Replication, AProbeComparesWhileOrdersFlow) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    auto standby_core = make_standby_core(shape());
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    std::atomic<bool> enough{false};
    std::thread trader{[&] {
        for (std::uint64_t round = 0; round < 200 && !enough.load(); ++round) {
            static_cast<void>(
                send_all(*primary, feed,
                         trading_stream(10 + round, 500,
                                        1'000'000 + 10'000 * static_cast<std::int64_t>(round))));
        }
    }};
    using Outcome = PipelinedExchangeCore::ProbeOutcome;
    int matched = 0;
    for (int attempt = 0; attempt < 40 && matched < 5; ++attempt) {
        const Outcome outcome = primary->probe_standby(10s);
        EXPECT_NE(outcome, Outcome::MISMATCHED) << "attempt " << attempt;
        EXPECT_NE(outcome, Outcome::UNANSWERED) << "attempt " << attempt;
        matched += outcome == Outcome::MATCHED ? 1 : 0;
    }
    enough = true;
    trader.join();
    EXPECT_GE(matched, 5) << "probes that compared while orders flowed";
    EXPECT_EQ(standby.counters().probes_mismatched, 0U);
    EXPECT_EQ(standby.counters().probes_matched, static_cast<std::uint64_t>(matched));

    primary->stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    standby.stop();
    ASSERT_FALSE(standby.failed()) << standby.failure();
}

TEST_P(Replication, AProbeAsksAboutItsOwnQueryWhileOtherReportsRunBeside) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    auto standby_core = make_standby_core(shape());
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    std::atomic<bool> enough{false};
    std::atomic<int> reports{0};
    std::thread reporter{[&] {
        while (!enough.load()) {
            if (primary->state_hash_report().has_value()) {
                reports.fetch_add(1);
            }
            if (primary->total_balance_report().has_value()) {
                reports.fetch_add(1);
            }
        }
    }};
    using Outcome = PipelinedExchangeCore::ProbeOutcome;
    int matched = 0;
    for (int attempt = 0; attempt < 20; ++attempt) {
        const Outcome outcome = primary->probe_standby(10s);
        EXPECT_EQ(outcome, Outcome::MATCHED) << "attempt " << attempt;
        matched += outcome == Outcome::MATCHED ? 1 : 0;
    }
    enough = true;
    reporter.join();
    EXPECT_GT(reports.load(), 0) << "no report ran beside the probes";
    EXPECT_EQ(standby.counters().probes_mismatched, 0U);
    EXPECT_EQ(standby.counters().probes_matched, static_cast<std::uint64_t>(matched));

    primary->stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    standby.stop();
    ASSERT_FALSE(standby.failed()) << standby.failure();
}

TEST_P(Replication, AProbeOfAStateThatDiffersSaysSo) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    auto standby_core = make_standby_core(shape());
    OrderCommand extra{};
    extra.command = OrderCommandType::ADD_USER;
    extra.uid = kFirstUid + kUsers + 1'000;
    ASSERT_TRUE(standby_core->replay_journal_record(extra, -1));
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    EXPECT_EQ(primary->probe_standby(10s), PipelinedExchangeCore::ProbeOutcome::MISMATCHED);
    EXPECT_EQ(standby.counters().probes_mismatched, 1U);
    primary->stop();
    standby.stop();
}

TEST_P(Replication, NothingIsAnsweredBeforeTheStandbyHoldsIt) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    std::atomic<std::int64_t> answered{0};
    primary->set_results_handler([&answered](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
            answered.fetch_add(1);
        }
    });
    auto standby_core = make_standby_core(shape());
    auto gate = std::make_unique<GateLink>(endpoint.connect());
    GateLink* gate_view = gate.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(gate));

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    const std::int64_t before = answered.load();

    gate_view->shut();
    const std::vector<OrderCommand> more = trading_stream(3, 200, 1'000);
    const std::int64_t last = send_all(*primary, feed, more);
    wait_until([&] { return standby.received() >= last; });
    ASSERT_GE(standby.received(), last) << "the standby never received them";
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(answered.load(), before) << "answered before the standby acknowledged";

    gate_view->open();
    ASSERT_TRUE(primary->await(last));
    EXPECT_GT(answered.load(), before);
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST_P(Replication, WhatWasSubmittedBeforeTheStartWaitsForTheStandbyToo) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    std::atomic<std::int64_t> answered{0};
    primary->set_results_handler([&answered](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
            answered.fetch_add(1);
        }
    });
    auto standby_core = make_standby_core(shape());
    auto gate = std::make_unique<GateLink>(endpoint.connect());
    GateLink* gate_view = gate.get();
    gate_view->shut();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(gate));

    std::int64_t last = -1;
    for (const OrderCommand& cmd : setup_stream()) {
        last = primary->submit_service(cmd);
        ASSERT_GE(last, 0);
    }
    primary->start();
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(answered.load(), 0) << "answered before the standby held it";

    gate_view->open();
    ASSERT_TRUE(primary->await(last));
    EXPECT_GT(answered.load(), 0);
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
}

TEST_P(Replication, AStandbyThatLosesItsLinkIsBroughtUpToDateWhenItComesBack) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape());
    auto standby_core = make_standby_core(shape());
    auto first = std::make_unique<GateLink>(endpoint.connect());
    GateLink* first_view = first.get();
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{}};
    standby.start(std::move(first));

    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(4, 1'000, 1'000))));

    first_view->shut();
    const std::int64_t unacknowledged = send_all(*primary, feed, trading_stream(11, 100, 50'000));
    wait_until([&] { return standby.received() >= unacknowledged; });
    ASSERT_GE(standby.received(), unacknowledged);
    EXPECT_LT(primary->stage_positions().replicated, unacknowledged);

    first_view->close();
    wait_until([&] { return standby.disconnected(); });
    ASSERT_TRUE(standby.disconnected());
    // Fewer than the ring holds: nothing is answered, so nothing frees a slot.
    const std::int64_t last = send_all(*primary, feed, trading_stream(5, 300, 100'000));
    std::this_thread::sleep_for(20ms);
    EXPECT_LT(primary->stage_positions().results, last);

    standby.stop();
    standby.start(endpoint.connect());
    ASSERT_TRUE(primary->await(last));
    primary->stop();
    standby.stop();
    ASSERT_FALSE(primary->failed()) << primary->failure().what;
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();

    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
    EXPECT_EQ(primary->replicator()->counters().connections, 2U);
}

TEST(Replication, APrimaryWithNoStandbyDoesNotHangOnStop) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, Shape{});
    primary->start();
    testing::PipelinedFeed feed{*primary};
    const std::int64_t last = send_all(*primary, feed, setup_stream());
    std::this_thread::sleep_for(20ms);
    EXPECT_LT(primary->stage_positions().results, last) << "answered with no standby";
    primary->stop();
    EXPECT_TRUE(primary->failed());
    EXPECT_NE(primary->failure().what.find("no standby"), std::string::npos)
        << primary->failure().what;
}

} // namespace
} // namespace oeme::core
