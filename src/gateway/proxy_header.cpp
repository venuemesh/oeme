// SPDX-License-Identifier: Apache-2.0

#include "oeme/gateway/proxy_header.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>

#include <algorithm>
#include <array>
#include <cstring>

namespace oeme::gateway {

namespace {

constexpr std::array<std::uint8_t, 12> kSignature{0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D,
                                                  0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A};
constexpr std::uint8_t kVersion2 = 0x20;
constexpr std::uint8_t kLocal = 0x00;
constexpr std::uint8_t kProxy = 0x01;
constexpr std::uint8_t kInet = 0x10;
constexpr std::uint8_t kInet6 = 0x20;
constexpr std::uint8_t kStream = 0x01;

std::uint8_t at(std::span<const std::byte> bytes, std::size_t i) noexcept {
    return std::to_integer<std::uint8_t>(bytes[i]);
}

} // namespace

ProxyHeader read_proxy_header(std::span<const std::byte> bytes) noexcept {
    // Checked as far as it has come, so a client that is not the terminator is refused early.
    const std::size_t seen = std::min(bytes.size(), kSignature.size());
    for (std::size_t i = 0; i < seen; ++i) {
        if (at(bytes, i) != kSignature[i]) {
            return {.kind = ProxyHeader::Kind::BAD, .length = 0, .peer = {}};
        }
    }
    if (bytes.size() < 16) {
        return {.kind = ProxyHeader::Kind::MORE, .length = 0, .peer = {}};
    }
    const std::uint8_t version_command = at(bytes, 12);
    const std::uint8_t family = at(bytes, 13);
    const std::size_t length = 16 + ((std::size_t{at(bytes, 14)} << 8) | at(bytes, 15));
    if ((version_command & 0xF0U) != kVersion2) {
        return {.kind = ProxyHeader::Kind::BAD, .length = 0, .peer = {}};
    }
    const std::uint8_t command = version_command & 0x0FU;
    if (command != kLocal && command != kProxy) {
        return {.kind = ProxyHeader::Kind::BAD, .length = 0, .peer = {}};
    }
    if (bytes.size() < length) {
        return {.kind = ProxyHeader::Kind::MORE, .length = length, .peer = {}};
    }
    if (command == kLocal) {
        return {.kind = ProxyHeader::Kind::LOCAL, .length = length, .peer = {}};
    }
    if ((family & 0x0FU) != kStream) {
        return {.kind = ProxyHeader::Kind::BAD, .length = 0, .peer = {}};
    }
    PeerKey peer{};
    if ((family & 0xF0U) == kInet && length >= 16 + 12) {
        std::uint32_t address = 0;
        std::memcpy(&address, bytes.data() + 16, sizeof(address));
        peer = ipv4_peer(address);
    } else if ((family & 0xF0U) == kInet6 && length >= 16 + 36) {
        // Keyed by the /64: the rest of the address is the client's to choose.
        std::memcpy(&peer.bits, bytes.data() + 16, sizeof(peer.bits));
        peer.v6 = true;
    } else {
        return {.kind = ProxyHeader::Kind::BAD, .length = 0, .peer = {}};
    }
    return {.kind = ProxyHeader::Kind::CLIENT, .length = length, .peer = peer};
}

std::string peer_text(const PeerKey& key) {
    if (!key.v6) {
        std::array<char, INET_ADDRSTRLEN> text{};
        in_addr address{};
        address.s_addr = static_cast<std::uint32_t>(key.bits);
        if (::inet_ntop(AF_INET, &address, text.data(), text.size()) == nullptr) {
            return {};
        }
        return text.data();
    }
    std::array<char, INET6_ADDRSTRLEN> text{};
    in6_addr address{};
    std::memcpy(&address, &key.bits, sizeof(key.bits));
    if (::inet_ntop(AF_INET6, &address, text.data(), text.size()) == nullptr) {
        return {};
    }
    return std::string{text.data()} + "/64";
}

} // namespace oeme::gateway
