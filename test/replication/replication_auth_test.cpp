// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/stream_feed.hpp"
#include "support/temp_folder.hpp"
#include "replication/replication_support.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

using namespace std::chrono_literals;
using namespace replication_testing;

PeerKey key_of(std::uint8_t fill, bool macs = true) {
    PeerKey key;
    key.secret.assign(kPeerKeyMinBytes, std::byte{fill});
    key.cluster = "test";
    key.frame_mac = macs;
    return key;
}

std::uint64_t fingerprint() {
    return config_fingerprint(ExchangeCoreConfig{});
}

std::unique_ptr<PipelinedExchangeCore> primary_of_epoch(std::uint64_t epoch) {
    auto core = std::make_unique<PipelinedExchangeCore>(ExchangeCoreConfig{},
                                                        PipelineConfig{.ring_buffer_size = 1'024,
                                                                       .journaling_enabled = true,
                                                                       .replication = true,
                                                                       .replica_on_loss = kDegrade,
                                                                       .replica_loss_timeout = 50ms,
                                                                       .replica_epoch = epoch,
                                                                       .msgs_in_group_limit = 64});
    add_symbols(*core);
    return core;
}

struct Wire {
    explicit Wire(std::unique_ptr<ReplicationLink> link_) : link{std::move(link_)} {}

    std::optional<ReplicationHeader> next(std::chrono::milliseconds wait = 5s) {
        const auto deadline = std::chrono::steady_clock::now() + wait;
        while (std::chrono::steady_clock::now() < deadline) {
            ReplicationHeader header;
            std::span<const std::byte> body;
            const MessageAssembler::Next got = in.next(header, body);
            if (got == MessageAssembler::Next::MESSAGE) {
                payload.assign(body.begin(), body.end());
                raw.assign(in.header_bytes().begin(), in.header_bytes().end());
                raw.insert(raw.end(), body.begin(), body.end());
                raw.insert(raw.end(), in.trailer().begin(), in.trailer().end());
                return header;
            }
            if (got == MessageAssembler::Next::DAMAGED) {
                return std::nullopt;
            }
            std::array<std::byte, 4'096> buffer{};
            const std::ptrdiff_t read = link->receive(buffer);
            if (read < 0) {
                return std::nullopt;
            }
            if (read == 0) {
                std::this_thread::sleep_for(100us);
                continue;
            }
            in.feed({buffer.data(), static_cast<std::size_t>(read)});
        }
        return std::nullopt;
    }

    static std::vector<std::byte> message(ReplicationMessage type,
                                          std::int64_t sequence,
                                          std::uint64_t epoch,
                                          std::span<const std::byte> body,
                                          MessageSeal* seal = nullptr) {
        std::vector<std::byte> out(kReplicationHeaderBytes + body.size());
        encode_replication_header(
            ReplicationHeader{.type = type,
                              .sequence = sequence,
                              .epoch = epoch,
                              .payload = static_cast<std::uint32_t>(body.size())},
            out.data());
        std::ranges::copy(body, out.begin() + kReplicationHeaderBytes);
        if (seal != nullptr) {
            const Sha256::Digest tag =
                seal->seal(std::span{out}.first(kReplicationHeaderBytes), body);
            out.insert(out.end(), tag.begin(), tag.end());
        }
        return out;
    }

    void send(std::span<const std::byte> bytes) { ASSERT_TRUE(link->send(bytes)); }

    bool closed(std::chrono::milliseconds wait = 5s) {
        const auto deadline = std::chrono::steady_clock::now() + wait;
        std::array<std::byte, 4'096> buffer{};
        while (std::chrono::steady_clock::now() < deadline) {
            const std::ptrdiff_t read = link->receive(buffer);
            if (read < 0) {
                return true;
            }
            if (read == 0) {
                std::this_thread::sleep_for(100us);
            }
        }
        return false;
    }

    std::unique_ptr<ReplicationLink> link;
    MessageAssembler in;
    std::vector<std::byte> payload;
    std::vector<std::byte> raw;
};

struct PlayedPrimary {
    PlayedPrimary(Wire& wire, const PeerKey& key) {
        const std::optional<ReplicationHeader> hello = wire.next();
        EXPECT_TRUE(hello.has_value() && hello->type == ReplicationMessage::HELLO);
        const std::optional<AuthHello> said = auth_hello(wire.payload);
        EXPECT_TRUE(said.has_value());
        if (!hello.has_value() || !said.has_value()) {
            return;
        }
        greeting = Greeting{.hello_epoch = hello->epoch,
                            .held = hello->sequence,
                            .hello = *said,
                            .primary_epoch = hello->epoch,
                            .primary_nonce = fresh_nonce()};
        std::vector<std::byte> body(greeting.primary_nonce.begin(), greeting.primary_nonce.end());
        const Sha256::Digest proof = greeting_proof(key, PeerRole::PRIMARY, greeting);
        body.insert(body.end(), proof.begin(), proof.end());
        wire.send(
            Wire::message(ReplicationMessage::CHALLENGE, hello->sequence, hello->epoch, body));
    }
    Greeting greeting;
};

TEST(PeerKey, AFileOfHexDigitsIsTheKeyAndAShortOrForeignOneIsRefused) {
    const PeerKeyFile good = parse_peer_key("  " + std::string(62, 'a') + "0F\n");
    EXPECT_TRUE(good.error.empty()) << good.error;
    ASSERT_EQ(good.secret.size(), 32U);
    EXPECT_EQ(good.secret.front(), std::byte{0xAA});
    EXPECT_EQ(good.secret.back(), std::byte{0x0F});
    EXPECT_FALSE(parse_peer_key(std::string(62, 'a')).error.empty()) << "31 bytes taken";
    EXPECT_FALSE(parse_peer_key(std::string(65, 'a')).error.empty()) << "half a byte taken";
    EXPECT_FALSE(parse_peer_key(std::string(63, 'a') + "g").error.empty()) << "a g taken";
    EXPECT_FALSE(parse_peer_key("").error.empty());
}

TEST(PeerKey, AKeyFileOthersMayReadIsRefused) {
    oeme::test::TempFolder folder{"peer_key"};
    const auto file = folder.path() / "cluster.key";
    {
        std::ofstream out{file};
        out << std::string(64, '7') << "\n";
    }
    std::filesystem::permissions(file, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write
                                           | std::filesystem::perms::group_read);
    const PeerKeyFile open = read_peer_key(file.string());
    EXPECT_TRUE(open.secret.empty());
    EXPECT_NE(open.error.find("chmod 600"), std::string::npos) << open.error;
    std::filesystem::permissions(file, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write);
    const PeerKeyFile kept = read_peer_key(file.string());
    EXPECT_TRUE(kept.error.empty()) << kept.error;
    EXPECT_EQ(kept.secret, std::vector<std::byte>(32, std::byte{0x77}));
    EXPECT_FALSE(read_peer_key((folder.path() / "none").string()).error.empty());
}

TEST(MessageSeal, ATagHoldsOnlyForItsDirectionItsPlaceAndItsBytes) {
    const PeerKey key = key_of(1);
    const Greeting greeting{.hello_epoch = 3,
                            .held = 10,
                            .hello = {},
                            .primary_epoch = 3,
                            .primary_nonce = fresh_nonce()};
    const std::array<std::byte, 4> header{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}};
    const std::array<std::byte, 3> payload{std::byte{5}, std::byte{6}, std::byte{7}};
    const auto first = MessageSeal{key, greeting, PeerRole::PRIMARY}.seal(header, payload);

    EXPECT_TRUE(MessageSeal(key, greeting, PeerRole::PRIMARY).open(header, payload, first));
    EXPECT_FALSE(MessageSeal(key, greeting, PeerRole::STANDBY).open(header, payload, first))
        << "a message sent back was taken";
    MessageSeal later{key, greeting, PeerRole::PRIMARY};
    static_cast<void>(later.seal(header, payload));
    EXPECT_FALSE(later.open(header, payload, first)) << "a message taken twice, or out of order";
    std::array<std::byte, 3> changed = payload;
    changed[1] ^= std::byte{1};
    EXPECT_FALSE(MessageSeal(key, greeting, PeerRole::PRIMARY).open(header, changed, first));
    Greeting other_link = greeting;
    other_link.hello.nonce[0] ^= std::byte{1};
    EXPECT_FALSE(MessageSeal(key, other_link, PeerRole::PRIMARY).open(header, payload, first))
        << "a tag of another link was taken";
    PeerKey other_cluster = key;
    other_cluster.cluster = "other";
    EXPECT_FALSE(
        MessageSeal(other_cluster, greeting, PeerRole::PRIMARY).open(header, payload, first));
    EXPECT_FALSE(MessageSeal(key_of(2), greeting, PeerRole::PRIMARY).open(header, payload, first));
}

TEST(PeerAuth, AProofBindsTheRoleTheClusterBothNoncesBothEpochsAndWhatTheStandbyHolds) {
    const PeerKey key = key_of(1);
    Greeting greeting{.hello_epoch = 4,
                      .held = 99,
                      .hello = {},
                      .primary_epoch = 4,
                      .primary_nonce = fresh_nonce()};
    greeting.hello = AuthHello{.fingerprint = 7, .frame_mac = true, .nonce = fresh_nonce()};
    const Sha256::Digest proof = greeting_proof(key, PeerRole::STANDBY, greeting);
    EXPECT_TRUE(same_digest(proof, greeting_proof(key, PeerRole::STANDBY, greeting)));
    EXPECT_FALSE(same_digest(proof, greeting_proof(key, PeerRole::PRIMARY, greeting)));
    const auto differs = [&](auto change) {
        Greeting changed = greeting;
        change(changed);
        return !same_digest(proof, greeting_proof(key, PeerRole::STANDBY, changed));
    };
    EXPECT_TRUE(differs([](Greeting& g) { g.hello_epoch = 5; }));
    EXPECT_TRUE(differs([](Greeting& g) { g.held = 98; }));
    EXPECT_TRUE(differs([](Greeting& g) { g.hello.fingerprint = 8; }));
    EXPECT_TRUE(differs([](Greeting& g) { g.hello.frame_mac = false; }));
    EXPECT_TRUE(differs([](Greeting& g) { g.hello.nonce[31] ^= std::byte{1}; }));
    EXPECT_TRUE(differs([](Greeting& g) { g.primary_epoch = 3; }));
    EXPECT_TRUE(differs([](Greeting& g) { g.primary_nonce[0] ^= std::byte{1}; }));
    PeerKey other = key;
    other.cluster = "tes";
    EXPECT_FALSE(same_digest(proof, greeting_proof(other, PeerRole::STANDBY, greeting)));

    const std::optional<AuthHello> back = auth_hello(auth_hello_payload(greeting.hello));
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->fingerprint, 7U);
    EXPECT_TRUE(back->frame_mac);
    EXPECT_EQ(back->nonce, greeting.hello.nonce);
    EXPECT_FALSE(auth_hello(hello_payload(7)).has_value());
}

TEST(PeerAuth, AStandbyWithTheRightKeyReplicatesAndOneWithAnotherIsRefused) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 200ms);
    primary->set_peer_key(key_of(1));
    primary->start();

    Wire stranger{endpoint.connect()};
    Greeting greeting{
        .hello_epoch = 0, .held = -1, .hello = {}, .primary_epoch = 0, .primary_nonce = {}};
    greeting.hello =
        AuthHello{.fingerprint = fingerprint(), .frame_mac = true, .nonce = fresh_nonce()};
    stranger.send(
        Wire::message(ReplicationMessage::HELLO, -1, 0, auth_hello_payload(greeting.hello)));
    const std::optional<ReplicationHeader> challenge = stranger.next();
    ASSERT_TRUE(challenge.has_value());
    ASSERT_EQ(challenge->type, ReplicationMessage::CHALLENGE);
    ASSERT_EQ(stranger.payload.size(), kChallengePayloadBytes);
    std::ranges::copy(std::span{stranger.payload}.first(kPeerNonceBytes),
                      greeting.primary_nonce.begin());
    EXPECT_TRUE(same_digest(std::span{stranger.payload}.subspan(kPeerNonceBytes),
                            greeting_proof(key_of(1), PeerRole::PRIMARY, greeting)))
        << "the primary did not prove the key";
    stranger.send(Wire::message(ReplicationMessage::PROOF, -1, 0,
                                greeting_proof(key_of(2), PeerRole::STANDBY, greeting)));
    EXPECT_TRUE(stranger.closed());
    EXPECT_EQ(primary->replicator()->counters().refused, 1U);
    EXPECT_EQ(primary->replicator()->counters().auth_failures, 1U);
    EXPECT_EQ(primary->replicator()->counters().connections, 0U);

    FakeStandby plain{endpoint.connect()};
    plain.send(ReplicationMessage::HELLO, -1, test_hello());
    wait_until([&] { return primary->replicator()->counters().refused > 1; });
    EXPECT_EQ(primary->replicator()->counters().auth_failures, 2U);

    auto wrong_core = make_standby_core(Shape{});
    StandbyReplica wrong{*wrong_core, nullptr, StandbyReplica::Config{.key = key_of(2)}};
    wrong.start(endpoint.connect());
    wait_until([&] { return wrong.disconnected(); });
    EXPECT_TRUE(wrong.disconnected());
    EXPECT_FALSE(wrong.failed()) << "an impostor halted the standby for good";
    EXPECT_EQ(wrong.counters().auth_failures, 1U);
    wrong.stop();

    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.key = key_of(1)}};
    standby.start(endpoint.connect());
    wait_until([&] { return primary->replicator()->connected(); });
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(5, 500, 1'000))));
    ASSERT_FALSE(primary->replicator()->degraded());
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value());
    EXPECT_TRUE(*agreed);
    EXPECT_EQ(standby.counters().auth_failures, 0U);
    EXPECT_EQ(primary->replicator()->counters().broken, 0U);
    primary->stop();
    standby.stop();
    EXPECT_FALSE(standby.failed()) << standby.failure();
}

TEST(PeerAuth, APrimaryThatDoesNotProveTheKeyIsRefusedByTheStandby) {
    auto [near, far] = memory_link_pair();
    auto core = make_standby_core(Shape{});
    StandbyReplica standby{*core, nullptr, StandbyReplica::Config{.key = key_of(1)}};
    standby.start(std::move(far));
    Wire impostor{std::move(near)};
    static_cast<void>(PlayedPrimary{impostor, key_of(2)});
    wait_until([&] { return standby.disconnected(); });
    EXPECT_TRUE(standby.disconnected());
    EXPECT_FALSE(standby.failed());
    EXPECT_EQ(standby.counters().auth_failures, 1U);
    EXPECT_EQ(standby.counters().acks, 0U);
    standby.stop();
}

TEST(PeerAuth, AHelloOfANewerEpochThatProvesNothingDoesNotFenceThePrimary) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    ASSERT_TRUE(journal.start_journal(0));
    auto primary = primary_of_epoch(3);
    primary->set_storage(journal);
    primary->set_replication(endpoint);
    primary->set_peer_key(key_of(1));
    primary->start();
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));

    FakeStandby plain{endpoint.connect()};
    plain.send_raw(hello_bytes(-1, 4));
    wait_until([&] { return primary->replicator()->counters().refused > 0; });
    EXPECT_FALSE(primary->failed()) << "fenced by a peer that proved nothing";

    Wire liar{endpoint.connect()};
    Greeting greeting{
        .hello_epoch = 4, .held = -1, .hello = {}, .primary_epoch = 3, .primary_nonce = {}};
    greeting.hello =
        AuthHello{.fingerprint = primary->fingerprint(), .frame_mac = true, .nonce = fresh_nonce()};
    liar.send(Wire::message(ReplicationMessage::HELLO, -1, 4, auth_hello_payload(greeting.hello)));
    ASSERT_TRUE(liar.next().has_value());
    std::ranges::copy(std::span{liar.payload}.first(kPeerNonceBytes),
                      greeting.primary_nonce.begin());
    liar.send(Wire::message(ReplicationMessage::PROOF, -1, 4,
                            greeting_proof(key_of(2), PeerRole::STANDBY, greeting)));
    EXPECT_TRUE(liar.closed());
    EXPECT_GE(primary->replicator()->counters().auth_failures, 2U);
    EXPECT_FALSE(primary->failed()) << "fenced by a peer that proved another key";

    // A HELLO answered with an old proof: the primary's nonce is new on every link.
    Wire replayer{endpoint.connect()};
    replayer.send(
        Wire::message(ReplicationMessage::HELLO, -1, 4, auth_hello_payload(greeting.hello)));
    ASSERT_TRUE(replayer.next().has_value());
    replayer.send(Wire::message(ReplicationMessage::PROOF, -1, 4,
                                greeting_proof(key_of(1), PeerRole::STANDBY, greeting)));
    EXPECT_TRUE(replayer.closed());
    EXPECT_FALSE(primary->failed()) << "fenced by a proof of another greeting";
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(71, 200, 1'000))));

    std::unique_ptr<ReplicationLink> link = endpoint.connect();
    MessageAssembler incoming;
    PeerSession session;
    EXPECT_EQ(greet_primary(*link, key_of(1), 4, -1, primary->fingerprint(), 5s, incoming, session),
              Greeted::OK);
    wait_until([&] { return primary->failed(); });
    ASSERT_TRUE(primary->failed());
    EXPECT_NE(primary->failure().what.find("fenced"), std::string::npos) << primary->failure().what;
    primary->stop();
}

struct GreetedPrimary {
    explicit GreetedPrimary(const PeerKey& key)
        : primary{make_primary(journal,
                               endpoint,
                               Shape{},
                               PipelineConfig{}.replica_retained_bytes,
                               1'024,
                               kDegrade,
                               5s)},
          wire{nullptr} {
        primary->set_peer_key(key);
        primary->start();
        wire.link = endpoint.connect();
        greeted = greet_primary(*wire.link, key, 0, -1, fingerprint(), 5s, wire.in, session);
        wait_until([&] { return primary->replicator()->counters().connections > 0; });
    }
    ~GreetedPrimary() { primary->stop(); }
    GreetedPrimary(const GreetedPrimary&) = delete;
    GreetedPrimary& operator=(const GreetedPrimary&) = delete;

    std::uint64_t broken() const { return primary->replicator()->counters().broken; }

    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    std::unique_ptr<PipelinedExchangeCore> primary;
    Wire wire;
    PeerSession session;
    Greeted greeted = Greeted::LOST;
};

TEST(PeerAuth, WithMacsOnTheStandbysForgedReplayedReorderedOrReflectedMessageBreaksTheLink) {
    const PeerKey key = key_of(1);
    {
        GreetedPrimary greeted{key};
        ASSERT_EQ(greeted.greeted, Greeted::OK);
        ASSERT_TRUE(greeted.session.out.active());
        ASSERT_TRUE(greeted.wire.next().has_value());
        EXPECT_TRUE(greeted.session.in.open(greeted.wire.in.header_bytes(), greeted.wire.payload,
                                            greeted.wire.in.trailer()));
        const std::vector<std::byte> ack =
            Wire::message(ReplicationMessage::ACK, -1, 0, {}, &greeted.session.out);
        greeted.wire.send(ack);
        std::this_thread::sleep_for(50ms);
        EXPECT_EQ(greeted.broken(), 0U) << "a proved message broke the link";
        greeted.wire.send(ack);
        wait_until([&] { return greeted.broken() > 0; });
        EXPECT_EQ(greeted.broken(), 1U) << "a message taken twice";
        EXPECT_EQ(greeted.primary->replicator()->counters().auth_failures, 1U);
    }
    {
        GreetedPrimary greeted{key};
        ASSERT_EQ(greeted.greeted, Greeted::OK);
        std::vector<std::byte> ack =
            Wire::message(ReplicationMessage::ACK, -1, 0, {}, &greeted.session.out);
        ack.back() ^= std::byte{1};
        greeted.wire.send(ack);
        wait_until([&] { return greeted.broken() > 0; });
        EXPECT_EQ(greeted.broken(), 1U) << "a forged tag was taken";
    }
    {
        GreetedPrimary greeted{key};
        ASSERT_EQ(greeted.greeted, Greeted::OK);
        const std::vector<std::byte> first =
            Wire::message(ReplicationMessage::ACK, -1, 0, {}, &greeted.session.out);
        const std::vector<std::byte> second =
            Wire::message(ReplicationMessage::ACK, -1, 0, {}, &greeted.session.out);
        greeted.wire.send(second);
        wait_until([&] { return greeted.broken() > 0; });
        EXPECT_EQ(greeted.broken(), 1U) << "a message out of order was taken";
    }
    {
        GreetedPrimary greeted{key};
        ASSERT_EQ(greeted.greeted, Greeted::OK);
        // The primary's first message sent back as the standby's first: only the direction differs.
        ASSERT_TRUE(greeted.wire.next().has_value());
        greeted.wire.send(greeted.wire.raw);
        wait_until([&] { return greeted.broken() > 0; });
        EXPECT_EQ(greeted.broken(), 1U) << "the primary's own message, sent back, was taken";
    }
}

TEST(PeerAuth, WithMacsOnThePrimarysForgedOrReplayedMessageBreaksTheStandbysLink) {
    const PeerKey key = key_of(1);
    for (const bool replay : {false, true}) {
        auto [near, far] = memory_link_pair();
        auto core = make_standby_core(Shape{});
        StandbyReplica standby{*core, nullptr, StandbyReplica::Config{.key = key}};
        standby.start(std::move(far));
        Wire primary{std::move(near)};
        const PlayedPrimary played{primary, key};
        const std::optional<ReplicationHeader> proof = primary.next();
        ASSERT_TRUE(proof.has_value());
        ASSERT_EQ(proof->type, ReplicationMessage::PROOF);
        EXPECT_TRUE(
            same_digest(primary.payload, greeting_proof(key, PeerRole::STANDBY, played.greeting)));
        MessageSeal seal{key, played.greeting, PeerRole::PRIMARY};
        std::vector<std::byte> beat =
            Wire::message(ReplicationMessage::HEARTBEAT, -1, 0, {}, &seal);
        primary.send(beat);
        std::this_thread::sleep_for(50ms);
        EXPECT_FALSE(standby.disconnected()) << "a proved heartbeat broke the link";
        if (replay) {
            primary.send(beat);
        } else {
            std::vector<std::byte> forged =
                Wire::message(ReplicationMessage::HEARTBEAT, 5, 0, {}, &seal);
            forged[kReplicationHeaderBytes + 1] ^= std::byte{0x10};
            primary.send(forged);
        }
        wait_until([&] { return standby.disconnected(); });
        EXPECT_TRUE(standby.disconnected()) << (replay ? "replayed" : "forged");
        EXPECT_FALSE(standby.failed()) << standby.failure();
        EXPECT_EQ(standby.counters().auth_failures, 1U);
        standby.stop();
    }
}

TEST(PeerAuth, WithMacsOffTheGreetingIsStillProvedAndTheMessagesCarryNoTag) {
    const PeerKey key = key_of(1, false);
    {
        GreetedPrimary greeted{key};
        ASSERT_EQ(greeted.greeted, Greeted::OK);
        EXPECT_FALSE(greeted.session.out.active());
        EXPECT_FALSE(greeted.session.in.active());
        // Two messages read back to back: a tag between them would damage the second.
        ASSERT_TRUE(greeted.wire.next().has_value());
        ASSERT_TRUE(greeted.wire.next().has_value());
        greeted.wire.send(Wire::message(ReplicationMessage::ACK, -1, 0, {}));
        std::this_thread::sleep_for(50ms);
        EXPECT_EQ(greeted.broken(), 0U);
    }
    {
        auto [near, far] = memory_link_pair();
        auto core = make_standby_core(Shape{});
        StandbyReplica standby{*core, nullptr, StandbyReplica::Config{.key = key}};
        standby.start(std::move(far));
        Wire impostor{std::move(near)};
        static_cast<void>(PlayedPrimary{impostor, key_of(2, false)});
        wait_until([&] { return standby.disconnected(); });
        EXPECT_EQ(standby.counters().auth_failures, 1U);
        standby.stop();
    }
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 200ms);
    primary->set_peer_key(key);
    primary->start();
    std::unique_ptr<ReplicationLink> wants = endpoint.connect();
    MessageAssembler incoming;
    PeerSession session;
    const Greeted greeted =
        greet_primary(*wants, key_of(1, true), 0, -1, fingerprint(), 1s, incoming, session);
    EXPECT_NE(greeted, Greeted::OK) << "one side with MACs and one without were joined";
    wait_until([&] { return primary->replicator()->counters().refused > 0; });
    EXPECT_EQ(primary->replicator()->counters().refused, 1U);

    auto standby_core = make_standby_core(Shape{});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.key = key}};
    standby.start(endpoint.connect());
    testing::PipelinedFeed feed{*primary};
    wait_until([&] { return primary->replicator()->connected(); });
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(9, 300, 1'000))));
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value());
    EXPECT_TRUE(*agreed);
    primary->stop();
    standby.stop();
}

TEST(PeerAuth, AKeyOnOneSideOnlyJoinsNothing) {
    MemoryEndpoint endpoint;
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, endpoint, Shape{}, PipelineConfig{}.replica_retained_bytes,
                                1'024, kDegrade, 200ms);
    primary->start();
    auto standby_core = make_standby_core(Shape{});
    StandbyReplica keyed{*standby_core, nullptr, StandbyReplica::Config{.key = key_of(1)}};
    keyed.start(endpoint.connect());
    wait_until([&] { return keyed.disconnected(); });
    EXPECT_TRUE(keyed.disconnected()) << "a standby with a key followed a primary without one";
    EXPECT_EQ(primary->replicator()->counters().refused, 1U);
    EXPECT_EQ(primary->replicator()->counters().connections, 0U);
    keyed.stop();
    primary->stop();
}

TEST(PeerAuth, ProvedAndWithMacsOverTcpAndOverFrameLinksThatLose) {
    const PeerKey key = key_of(3);
    {
        TcpEndpoint endpoint{0, "127.0.0.1"};
        MemorySnapshotStorage journal;
        auto primary = make_primary(journal, endpoint, Shape{2, 2});
        primary->set_peer_key(key);
        auto standby_core = make_standby_core(Shape{2, 2});
        StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.key = key}};
        primary->start();
        standby.start(tcp_connect("127.0.0.1", endpoint.port(), 2s));
        testing::PipelinedFeed feed{*primary};
        ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
        ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(17, 2'000, 1'000))));
        const std::optional<bool> agreed = primary->probe_replica(10s);
        ASSERT_TRUE(agreed.has_value());
        EXPECT_TRUE(*agreed);
        primary->stop();
        standby.stop();
        EXPECT_EQ(primary->replicator()->counters().auth_failures, 0U);
    }
    auto [a, b] =
        memory_frame_ports(FrameFaults{.drop = 0.01, .repeat = 0.01, .reorder = 0.01, .seed = 5});
    FrameHub primary_hub{std::move(a)};
    FrameHub standby_hub{std::move(b)};
    std::unique_ptr<ReplicationEndpoint> endpoint = primary_hub.listen();
    MemorySnapshotStorage journal;
    auto primary = make_primary(journal, *endpoint, Shape{2, 2});
    primary->set_peer_key(key);
    auto standby_core = make_standby_core(Shape{2, 2});
    StandbyReplica standby{*standby_core, nullptr, StandbyReplica::Config{.key = key}};
    primary->start();
    std::unique_ptr<ReplicationLink> link = standby_hub.connect(5s);
    ASSERT_NE(link, nullptr);
    standby.start(std::move(link));
    testing::PipelinedFeed feed{*primary};
    ASSERT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    ASSERT_TRUE(primary->await(send_all(*primary, feed, trading_stream(19, 2'000, 1'000))));
    const std::optional<bool> agreed = primary->probe_replica(10s);
    ASSERT_TRUE(agreed.has_value());
    EXPECT_TRUE(*agreed);
    primary->stop();
    standby.stop();
    ASSERT_FALSE(standby.failed()) << standby.failure();
    standby_core->settle_replay();
    EXPECT_EQ(standby_core->state_hash_stopped().hashes, primary->state_hash_stopped().hashes);
}

} // namespace
} // namespace oeme::core
