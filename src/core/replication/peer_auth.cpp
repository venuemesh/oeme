// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/peer_auth.hpp"

#include <algorithm>
#include <cerrno>
#include <fstream>
#include <sstream>
#include <system_error>
#include <thread>

#include <sys/random.h>
#include <sys/stat.h>

namespace oeme::core {

namespace {

constexpr std::string_view kPrimaryProof = "oeme replication v1 primary proof";
constexpr std::string_view kStandbyProof = "oeme replication v1 standby proof";
constexpr std::string_view kSessionKey = "oeme replication v1 session key";
// Of one length, so that neither can be read as the other with a count beside it.
constexpr std::string_view kFromPrimary = "primary to standby";
constexpr std::string_view kFromStandby = "standby to primary";
static_assert(kPrimaryProof.size() == kStandbyProof.size());
static_assert(kFromPrimary.size() == kFromStandby.size());

constexpr std::size_t kGreetingBytes = 8 + 8 + 8 + 1 + kPeerNonceBytes + 8 + kPeerNonceBytes;

void put_u64(std::byte* out, std::uint64_t value) noexcept {
    for (int i = 0; i < 8; ++i) {
        out[i] = static_cast<std::byte>(value >> (8 * i));
    }
}

std::uint64_t get_u64(const std::byte* in) noexcept {
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value |= static_cast<std::uint64_t>(in[i]) << (8 * i);
    }
    return value;
}

std::span<const std::byte> bytes_of(std::string_view text) noexcept {
    return std::as_bytes(std::span{text.data(), text.size()});
}

/// The cluster's name with its length before it, so that no name runs into what follows.
struct NamedCluster {
    explicit NamedCluster(const std::string& cluster) noexcept : name{bytes_of(cluster)} {
        put_u64(length.data(), name.size());
    }
    std::array<std::byte, 8> length{};
    std::span<const std::byte> name;
};

std::array<std::byte, kGreetingBytes> greeting_bytes(const Greeting& greeting) noexcept {
    std::array<std::byte, kGreetingBytes> out{};
    std::byte* at = out.data();
    put_u64(at, greeting.hello_epoch);
    put_u64(at + 8, static_cast<std::uint64_t>(greeting.held));
    put_u64(at + 16, greeting.hello.fingerprint);
    at[24] = std::byte{greeting.hello.frame_mac ? std::uint8_t{1} : std::uint8_t{0}};
    std::ranges::copy(greeting.hello.nonce, at + 25);
    put_u64(at + 25 + kPeerNonceBytes, greeting.primary_epoch);
    std::ranges::copy(greeting.primary_nonce, at + 33 + kPeerNonceBytes);
    return out;
}

int hex_digit(char c) noexcept {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }
    return -1;
}

} // namespace

PeerKeyFile parse_peer_key(std::string_view text) {
    const std::size_t first = text.find_first_not_of(" \t\r\n");
    const std::size_t last = text.find_last_not_of(" \t\r\n");
    const std::string_view hex =
        first == std::string_view::npos ? std::string_view{} : text.substr(first, last - first + 1);
    if (hex.size() % 2 != 0 || hex.size() < 2 * kPeerKeyMinBytes) {
        return {.secret = {},
                .error = "the key is " + std::to_string(kPeerKeyMinBytes)
                         + " bytes or more, as an even number of hex digits"};
    }
    PeerKeyFile out;
    out.secret.reserve(hex.size() / 2);
    for (std::size_t i = 0; i < hex.size(); i += 2) {
        const int high = hex_digit(hex[i]);
        const int low = hex_digit(hex[i + 1]);
        if (high < 0 || low < 0) {
            return {.secret = {}, .error = "the key holds something other than hex digits"};
        }
        out.secret.push_back(static_cast<std::byte>(high * 16 + low));
    }
    return out;
}

PeerKeyFile read_peer_key(const std::string& path) {
    struct stat status{};
    if (::stat(path.c_str(), &status) != 0) {
        return {.secret = {}, .error = path + ": cannot be read"};
    }
    if ((status.st_mode & (S_IRWXG | S_IRWXO)) != 0) {
        return {.secret = {},
                .error = path + ": holds the cluster's key, and others may read it: chmod 600"};
    }
    std::ifstream in{path};
    if (!in) {
        return {.secret = {}, .error = path + ": cannot be read"};
    }
    std::ostringstream text;
    text << in.rdbuf();
    PeerKeyFile out = parse_peer_key(text.str());
    if (!out.error.empty()) {
        out.error = path + ": " + out.error;
    }
    return out;
}

PeerNonce fresh_nonce() {
    PeerNonce out{};
    std::size_t have = 0;
    while (have < out.size()) {
        const ssize_t got = ::getrandom(out.data() + have, out.size() - have, 0);
        if (got < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::system_error{errno, std::generic_category(), "getrandom"};
        }
        have += static_cast<std::size_t>(got);
    }
    return out;
}

std::array<std::byte, kAuthHelloPayloadBytes> auth_hello_payload(const AuthHello& hello) noexcept {
    std::array<std::byte, kAuthHelloPayloadBytes> out{};
    put_u64(out.data(), hello.fingerprint);
    out[8] = std::byte{hello.frame_mac ? std::uint8_t{1} : std::uint8_t{0}};
    std::ranges::copy(hello.nonce, out.begin() + 16);
    return out;
}

std::optional<AuthHello> auth_hello(std::span<const std::byte> payload) noexcept {
    if (payload.size() != kAuthHelloPayloadBytes
        || std::ranges::any_of(payload.subspan(9, 7), [](std::byte b) { return b != std::byte{0}; })
        || static_cast<std::uint8_t>(payload[8]) > 1) {
        return std::nullopt;
    }
    AuthHello out{.fingerprint = get_u64(payload.data()), .frame_mac = payload[8] == std::byte{1}};
    std::ranges::copy(payload.subspan(16, kPeerNonceBytes), out.nonce.begin());
    return out;
}

Sha256::Digest greeting_proof(const PeerKey& key,
                              PeerRole prover,
                              const Greeting& greeting) noexcept {
    const NamedCluster cluster{key.cluster};
    const std::array<std::byte, kGreetingBytes> bytes = greeting_bytes(greeting);
    return hmac_sha256(key.secret,
                       {bytes_of(prover == PeerRole::PRIMARY ? kPrimaryProof : kStandbyProof),
                        cluster.length, cluster.name, bytes});
}

MessageSeal::MessageSeal(const PeerKey& key, const Greeting& greeting, PeerRole sender) noexcept
    : sender_{sender}, active_{true} {
    // Both nonces are in it: a tag of one link is worth nothing on another.
    const NamedCluster cluster{key.cluster};
    const std::array<std::byte, kGreetingBytes> bytes = greeting_bytes(greeting);
    key_ = hmac_sha256(key.secret, {bytes_of(kSessionKey), cluster.length, cluster.name, bytes});
}

Sha256::Digest MessageSeal::seal(std::span<const std::byte> header,
                                 std::span<const std::byte> payload) noexcept {
    std::array<std::byte, 8> count{};
    put_u64(count.data(), count_);
    ++count_;
    return hmac_sha256(key_, {bytes_of(sender_ == PeerRole::PRIMARY ? kFromPrimary : kFromStandby),
                              count, header, payload});
}

bool MessageSeal::open(std::span<const std::byte> header,
                       std::span<const std::byte> payload,
                       std::span<const std::byte> tag) noexcept {
    return same_digest(seal(header, payload), tag);
}

Greeted greet_primary(ReplicationLink& link,
                      const PeerKey& key,
                      std::uint64_t epoch,
                      std::int64_t held,
                      std::uint64_t fingerprint,
                      std::chrono::milliseconds wait,
                      MessageAssembler& incoming,
                      PeerSession& session,
                      const std::atomic<bool>* stop) {
    session = PeerSession{};
    std::array<std::byte, kReplicationHeaderBytes> header{};
    if (!key.authenticates()) {
        const std::array<std::byte, kHelloPayloadBytes> payload = hello_payload(fingerprint);
        encode_replication_header(ReplicationHeader{.type = ReplicationMessage::HELLO,
                                                    .sequence = held,
                                                    .epoch = epoch,
                                                    .payload = kHelloPayloadBytes},
                                  header.data());
        return link.send(header) && link.send(payload) ? Greeted::OK : Greeted::LOST;
    }

    Greeting greeting{.hello_epoch = epoch,
                      .held = held,
                      .hello = AuthHello{.fingerprint = fingerprint,
                                         .frame_mac = key.frame_mac,
                                         .nonce = fresh_nonce()}};
    const std::array<std::byte, kAuthHelloPayloadBytes> hello = auth_hello_payload(greeting.hello);
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::HELLO,
                                                .sequence = held,
                                                .epoch = epoch,
                                                .payload = kAuthHelloPayloadBytes},
                              header.data());
    if (!link.send(header) || !link.send(hello)) {
        return Greeted::LOST;
    }

    const auto deadline = std::chrono::steady_clock::now() + wait;
    std::array<std::byte, 4'096> buffer{};
    ReplicationHeader challenge;
    std::span<const std::byte> payload;
    for (;;) {
        const MessageAssembler::Next next = incoming.next(challenge, payload);
        if (next == MessageAssembler::Next::MESSAGE) {
            break;
        }
        if (next == MessageAssembler::Next::DAMAGED) {
            return Greeted::REFUSED;
        }
        if (std::chrono::steady_clock::now() >= deadline
            || (stop != nullptr && stop->load(std::memory_order_acquire))) {
            return Greeted::LOST;
        }
        const std::ptrdiff_t got = link.receive(buffer);
        if (got < 0) {
            return Greeted::LOST;
        }
        if (got == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds{50});
            continue;
        }
        incoming.feed({buffer.data(), static_cast<std::size_t>(got)});
    }
    if (challenge.type != ReplicationMessage::CHALLENGE
        || payload.size() != kChallengePayloadBytes) {
        return Greeted::REFUSED;
    }
    greeting.primary_epoch = challenge.epoch;
    std::ranges::copy(payload.first(kPeerNonceBytes), greeting.primary_nonce.begin());
    if (!same_digest(payload.subspan(kPeerNonceBytes),
                     greeting_proof(key, PeerRole::PRIMARY, greeting))) {
        return Greeted::REFUSED;
    }

    const Sha256::Digest proof = greeting_proof(key, PeerRole::STANDBY, greeting);
    std::array<std::byte, kReplicationHeaderBytes + kPeerTagBytes> answer{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::PROOF,
                                                .sequence = held,
                                                .epoch = epoch,
                                                .payload = kPeerTagBytes},
                              answer.data());
    std::ranges::copy(proof, answer.begin() + kReplicationHeaderBytes);
    if (!link.send(answer)) {
        return Greeted::LOST;
    }
    session.primary_epoch = challenge.epoch;
    if (key.macs()) {
        session.out = MessageSeal{key, greeting, PeerRole::STANDBY};
        session.in = MessageSeal{key, greeting, PeerRole::PRIMARY};
        incoming.set_trailer(kPeerTagBytes);
    }
    return Greeted::OK;
}

Received receive_message(ReplicationLink& link,
                         MessageAssembler& incoming,
                         MessageSeal& in,
                         std::chrono::milliseconds wait,
                         ReplicationHeader& header,
                         std::span<const std::byte>& payload,
                         const std::atomic<bool>* stop) {
    const auto deadline = std::chrono::steady_clock::now() + wait;
    std::array<std::byte, 64 * 1'024> buffer{};
    for (;;) {
        const MessageAssembler::Next next = incoming.next(header, payload);
        if (next == MessageAssembler::Next::MESSAGE) {
            if (in.active() && !in.open(incoming.header_bytes(), payload, incoming.trailer())) {
                return Received::FORGED;
            }
            return Received::MESSAGE;
        }
        if (next == MessageAssembler::Next::DAMAGED) {
            return Received::DAMAGED;
        }
        if (std::chrono::steady_clock::now() >= deadline
            || (stop != nullptr && stop->load(std::memory_order_acquire))) {
            return Received::LOST;
        }
        const std::ptrdiff_t got = link.receive(buffer);
        if (got < 0) {
            return Received::LOST;
        }
        if (got == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds{50});
            continue;
        }
        incoming.feed({buffer.data(), static_cast<std::size_t>(got)});
    }
}

Greeted accept_standby(ReplicationLink& link,
                       const PeerKey& key,
                       std::uint64_t epoch,
                       std::uint64_t fingerprint,
                       std::chrono::milliseconds wait,
                       MessageAssembler& incoming,
                       PeerSession& session,
                       StandbyGreeting& greeting) {
    session = PeerSession{};
    session.primary_epoch = epoch;
    MessageSeal none;
    ReplicationHeader header;
    std::span<const std::byte> payload;
    if (receive_message(link, incoming, none, wait, header, payload) != Received::MESSAGE) {
        return Greeted::LOST;
    }
    if (header.type != ReplicationMessage::HELLO) {
        return Greeted::REFUSED;
    }
    if (!key.authenticates()) {
        if (hello_fingerprint(payload) != fingerprint) {
            return Greeted::REFUSED;
        }
        greeting = StandbyGreeting{.epoch = header.epoch, .held = header.sequence};
        return Greeted::OK;
    }
    const std::optional<AuthHello> hello = auth_hello(payload);
    if (!hello.has_value() || hello->fingerprint != fingerprint
        || hello->frame_mac != key.frame_mac) {
        return Greeted::REFUSED;
    }
    const Greeting proved{.hello_epoch = header.epoch,
                          .held = header.sequence,
                          .hello = *hello,
                          .primary_epoch = epoch,
                          .primary_nonce = fresh_nonce()};
    const Sha256::Digest proof = greeting_proof(key, PeerRole::PRIMARY, proved);
    std::array<std::byte, kReplicationHeaderBytes + kChallengePayloadBytes> out{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::CHALLENGE,
                                                .sequence = header.sequence,
                                                .epoch = epoch,
                                                .payload = kChallengePayloadBytes},
                              out.data());
    std::ranges::copy(proved.primary_nonce, out.begin() + kReplicationHeaderBytes);
    std::ranges::copy(proof, out.begin() + kReplicationHeaderBytes + kPeerNonceBytes);
    if (!link.send(out)) {
        return Greeted::LOST;
    }
    if (receive_message(link, incoming, none, wait, header, payload) != Received::MESSAGE) {
        return Greeted::LOST;
    }
    if (header.type != ReplicationMessage::PROOF
        || !same_digest(payload, greeting_proof(key, PeerRole::STANDBY, proved))) {
        return Greeted::REFUSED;
    }
    if (key.macs()) {
        session.out = MessageSeal{key, proved, PeerRole::PRIMARY};
        session.in = MessageSeal{key, proved, PeerRole::STANDBY};
        incoming.set_trailer(kPeerTagBytes);
    }
    greeting = StandbyGreeting{.epoch = proved.hello_epoch, .held = proved.held};
    return Greeted::OK;
}

bool send_sealed(ReplicationLink& link,
                 MessageSeal& seal,
                 std::span<const std::byte> header,
                 std::span<const std::byte> payload,
                 std::vector<std::byte>& scratch) {
    if (!seal.active()) {
        if (payload.empty()) {
            return link.send(header);
        }
        if (header.data() + header.size() == payload.data()) {
            return link.send({header.data(), header.size() + payload.size()});
        }
        return link.send(header) && link.send(payload);
    }
    // One send: a tag on its own would cost a segment of its own.
    const Sha256::Digest tag = seal.seal(header, payload);
    scratch.resize(header.size() + payload.size() + tag.size());
    std::ranges::copy(header, scratch.begin());
    std::ranges::copy(payload, scratch.begin() + static_cast<std::ptrdiff_t>(header.size()));
    std::ranges::copy(tag, scratch.end() - static_cast<std::ptrdiff_t>(tag.size()));
    return link.send(scratch);
}

} // namespace oeme::core
