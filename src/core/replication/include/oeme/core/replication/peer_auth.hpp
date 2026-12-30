// SPDX-License-Identifier: Apache-2.0

#pragma once

// Keyed greeting: HELLO 48 B (fingerprint|flags|7 zeros|nonce), CHALLENGE 64 B (nonce|proof),
// PROOF 32 B. With MACs on, each later message carries a 32-byte tag its header does not count.

#include "oeme/core/common/sha256.hpp"
#include "oeme/core/replication/replication.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::core {

struct PeerKey {
    std::vector<std::byte> secret;
    /// Bound into every proof, so that one key given to two clusters does not join them.
    std::string cluster;
    bool frame_mac = true;

    [[nodiscard]] bool authenticates() const noexcept { return !secret.empty(); }
    [[nodiscard]] bool macs() const noexcept { return authenticates() && frame_mac; }
};

inline constexpr std::size_t kPeerKeyMinBytes = 32;
inline constexpr std::size_t kPeerNonceBytes = 32;
inline constexpr std::size_t kPeerTagBytes = Sha256::kDigestBytes;
using PeerNonce = std::array<std::byte, kPeerNonceBytes>;

struct PeerKeyFile {
    std::vector<std::byte> secret;
    std::string error;
};

[[nodiscard]] PeerKeyFile parse_peer_key(std::string_view text);
[[nodiscard]] PeerKeyFile read_peer_key(const std::string& path);

[[nodiscard]] PeerNonce fresh_nonce();

inline constexpr std::size_t kAuthHelloPayloadBytes = 48;
inline constexpr std::size_t kChallengePayloadBytes = kPeerNonceBytes + kPeerTagBytes;

struct AuthHello {
    std::uint64_t fingerprint = 0;
    bool frame_mac = false;
    PeerNonce nonce{};
};
[[nodiscard]] std::array<std::byte, kAuthHelloPayloadBytes> auth_hello_payload(
    const AuthHello& hello) noexcept;
[[nodiscard]] std::optional<AuthHello> auth_hello(std::span<const std::byte> payload) noexcept;

struct Greeting {
    std::uint64_t hello_epoch = 0;
    std::int64_t held = -1;
    AuthHello hello;
    std::uint64_t primary_epoch = 0;
    PeerNonce primary_nonce{};
};

enum class PeerRole : std::uint8_t { PRIMARY, STANDBY };

[[nodiscard]] Sha256::Digest greeting_proof(const PeerKey& key,
                                            PeerRole prover,
                                            const Greeting& greeting) noexcept;

/// A tag covers direction, count, header and payload: no forging, replay, reordering or echo.
class MessageSeal {
public:
    MessageSeal() = default;
    MessageSeal(const PeerKey& key, const Greeting& greeting, PeerRole sender) noexcept;

    [[nodiscard]] bool active() const noexcept { return active_; }
    [[nodiscard]] Sha256::Digest seal(std::span<const std::byte> header,
                                      std::span<const std::byte> payload) noexcept;
    [[nodiscard]] bool open(std::span<const std::byte> header,
                            std::span<const std::byte> payload,
                            std::span<const std::byte> tag) noexcept;

private:
    Sha256::Digest key_{};
    PeerRole sender_ = PeerRole::PRIMARY;
    std::uint64_t count_ = 0;
    bool active_ = false;
};

struct PeerSession {
    MessageSeal out;
    MessageSeal in;
    std::uint64_t primary_epoch = 0;
};

enum class Greeted {
    OK,
    LOST,
    REFUSED,
};

/// Bytes that came after the greeting stay in `incoming`.
[[nodiscard]] Greeted greet_primary(ReplicationLink& link,
                                    const PeerKey& key,
                                    std::uint64_t epoch,
                                    std::int64_t held,
                                    std::uint64_t fingerprint,
                                    std::chrono::milliseconds wait,
                                    MessageAssembler& incoming,
                                    PeerSession& session,
                                    const std::atomic<bool>* stop = nullptr);

struct StandbyGreeting {
    std::uint64_t epoch = 0;
    std::int64_t held = -1;
};

/// Only with no replicator running; a standby of any epoch is accepted, the caller decides.
[[nodiscard]] Greeted accept_standby(ReplicationLink& link,
                                     const PeerKey& key,
                                     std::uint64_t epoch,
                                     std::uint64_t fingerprint,
                                     std::chrono::milliseconds wait,
                                     MessageAssembler& incoming,
                                     PeerSession& session,
                                     StandbyGreeting& greeting);

enum class Received {
    MESSAGE,
    LOST,
    DAMAGED,
    FORGED,
};
[[nodiscard]] Received receive_message(ReplicationLink& link,
                                       MessageAssembler& incoming,
                                       MessageSeal& in,
                                       std::chrono::milliseconds wait,
                                       ReplicationHeader& header,
                                       std::span<const std::byte>& payload,
                                       const std::atomic<bool>* stop = nullptr);

[[nodiscard]] bool send_sealed(ReplicationLink& link,
                               MessageSeal& seal,
                               std::span<const std::byte> header,
                               std::span<const std::byte> payload,
                               std::vector<std::byte>& scratch);

} // namespace oeme::core
