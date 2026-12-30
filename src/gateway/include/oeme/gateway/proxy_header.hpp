// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

namespace oeme::gateway {

/// An IPv4 address or an IPv6 /64, unfolded, so no prefix can be chosen to share another's count.
struct PeerKey {
    /// IPv4: the address in network order, low 32 bits; IPv6: its first 8 bytes.
    std::uint64_t bits = 0;
    bool v6 = false;
    friend bool operator==(const PeerKey&, const PeerKey&) = default;
};

/// `address` in network order.
[[nodiscard]] constexpr PeerKey ipv4_peer(std::uint32_t address) noexcept {
    return PeerKey{.bits = address, .v6 = false};
}

/// The maps hold only live connections, so a crafted collision costs a probe, not a refusal.
struct PeerKeyHash {
    [[nodiscard]] std::size_t operator()(const PeerKey& key) const noexcept {
        std::uint64_t x = key.bits ^ (key.v6 ? 0x9E37'79B9'7F4A'7C15ULL : 0);
        x = (x ^ (x >> 30U)) * 0xBF58'476D'1CE4'E5B9ULL;
        x = (x ^ (x >> 27U)) * 0x94D0'49BB'1331'11EBULL;
        return x ^ (x >> 31U); // size_t is 64 bits on every target
    }
};

[[nodiscard]] std::string peer_text(const PeerKey& key);

struct ProxyHeader {
    enum class Kind {
        MORE,
        BAD,
        LOCAL, ///< the terminator's health check: the socket's address stands
        CLIENT,
    };
    Kind kind = Kind::MORE;
    std::size_t length = 0; ///< address and TLVs included
    PeerKey peer{};
};

inline constexpr std::size_t kMostProxyHeader = 16 + 0xFFFF;

[[nodiscard]] ProxyHeader read_proxy_header(std::span<const std::byte> bytes) noexcept;

} // namespace oeme::gateway
