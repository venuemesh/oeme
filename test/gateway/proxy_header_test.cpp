// SPDX-License-Identifier: Apache-2.0

#include "oeme/gateway/proxy_header.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>

#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

namespace oeme::gateway {
namespace {

std::vector<std::byte> header(std::uint8_t command,
                              std::uint8_t family,
                              const std::vector<std::uint8_t>& address) {
    std::vector<std::uint8_t> raw{0x0D,
                                  0x0A,
                                  0x0D,
                                  0x0A,
                                  0x00,
                                  0x0D,
                                  0x0A,
                                  0x51,
                                  0x55,
                                  0x49,
                                  0x54,
                                  0x0A,
                                  static_cast<std::uint8_t>(0x20 | command),
                                  family,
                                  static_cast<std::uint8_t>(address.size() >> 8),
                                  static_cast<std::uint8_t>(address.size() & 0xFF)};
    raw.insert(raw.end(), address.begin(), address.end());
    std::vector<std::byte> out;
    for (const std::uint8_t b : raw) {
        out.push_back(static_cast<std::byte>(b));
    }
    return out;
}

/// 198.51.100.3 port 5000 to 203.0.113.1 port 9000, and what a TLV adds.
std::vector<std::uint8_t> inet(std::size_t tlv_bytes = 0) {
    std::vector<std::uint8_t> address{198, 51, 100, 3, 203, 0, 113, 1, 0x13, 0x88, 0x23, 0x28};
    address.resize(address.size() + tlv_bytes, 0);
    return address;
}

TEST(ProxyHeader, AClientsIpv4AddressIsReadAsTheSocketWouldGiveIt) {
    const std::vector<std::byte> bytes = header(0x1, 0x11, inet());
    const ProxyHeader read = read_proxy_header(bytes);
    EXPECT_EQ(read.kind, ProxyHeader::Kind::CLIENT);
    EXPECT_EQ(read.length, 28U);
    in_addr expected{};
    ASSERT_EQ(::inet_pton(AF_INET, "198.51.100.3", &expected), 1);
    EXPECT_EQ(read.peer, ipv4_peer(expected.s_addr));
}

TEST(ProxyHeader, TlvsAfterTheAddressesArePartOfTheHeader) {
    std::vector<std::byte> bytes = header(0x1, 0x11, inet(7));
    bytes.push_back(std::byte{0x42});
    const ProxyHeader read = read_proxy_header(bytes);
    EXPECT_EQ(read.kind, ProxyHeader::Kind::CLIENT);
    EXPECT_EQ(read.length, 35U);
}

TEST(ProxyHeader, AnIpv6AddressCountsByItsSixtyFourBitPrefix) {
    std::vector<std::uint8_t> address(36, 0);
    for (std::size_t i = 0; i < 16; ++i) {
        address[i] = static_cast<std::uint8_t>(i + 1);
    }
    const ProxyHeader read = read_proxy_header(header(0x1, 0x21, address));
    EXPECT_EQ(read.kind, ProxyHeader::Kind::CLIENT);
    EXPECT_EQ(read.length, 52U);
    PeerKey prefix{.bits = 0, .v6 = true};
    std::memcpy(&prefix.bits, address.data(), sizeof(prefix.bits));
    EXPECT_EQ(read.peer, prefix);
}

std::vector<std::uint8_t> inet6(const char* source) {
    in6_addr from{};
    EXPECT_EQ(::inet_pton(AF_INET6, source, &from), 1) << source;
    std::vector<std::uint8_t> address(36, 0);
    std::memcpy(address.data(), &from, sizeof(from));
    address[31] = 1;
    return address;
}

PeerKey v6_peer(const char* source) {
    return read_proxy_header(header(0x1, 0x21, inet6(source))).peer;
}

TEST(ProxyHeader, AddressesOfOneSixtyFourAreOneKeyAndOtherNetworksAnother) {
    const PeerKey one = v6_peer("2001:db8:1:2::1");
    EXPECT_TRUE(one.v6);
    EXPECT_EQ(v6_peer("2001:db8:1:2:ffff:ffff:ffff:fffe"), one);
    EXPECT_EQ(v6_peer("2001:db8:1:2:8000::"), one);
    EXPECT_NE(v6_peer("2001:db8:1:3::1"), one);
    EXPECT_NE(v6_peer("2001:db9:1:2::1"), one);
    EXPECT_NE(PeerKeyHash{}(v6_peer("2001:db8:1:3::1")), PeerKeyHash{}(one));
}

TEST(ProxyHeader, NoIpv6PrefixIsTheKeyOfAnIpv4Address) {
    // A /64 must not choose interface bits that give a victim's IPv4 key and take its slots.
    in_addr victim{};
    ASSERT_EQ(::inet_pton(AF_INET, "198.51.100.3", &victim), 1);
    const PeerKey v4 = ipv4_peer(victim.s_addr);
    std::vector<std::uint8_t> address(36, 0);
    std::memcpy(address.data(), &v4.bits, sizeof(v4.bits));
    const PeerKey v6 = read_proxy_header(header(0x1, 0x21, address)).peer;
    EXPECT_EQ(v6.bits, v4.bits);
    EXPECT_NE(v6, v4);
    EXPECT_NE(PeerKeyHash{}(v6), PeerKeyHash{}(v4));
}

TEST(ProxyHeader, AKeyIsWrittenAsAnAddressOrAPrefix) {
    in_addr v4{};
    ASSERT_EQ(::inet_pton(AF_INET, "198.51.100.3", &v4), 1);
    EXPECT_EQ(peer_text(ipv4_peer(v4.s_addr)), "198.51.100.3");
    EXPECT_EQ(peer_text(v6_peer("2001:db8:1:2:aaaa:bbbb:cccc:dddd")), "2001:db8:1:2::/64");
    EXPECT_EQ(peer_text(PeerKey{.bits = 0, .v6 = true}), "::/64");
    EXPECT_EQ(peer_text(PeerKey{}), "0.0.0.0");
}

TEST(ProxyHeader, ATerminatorsOwnConnectionIsLocal) {
    const ProxyHeader read = read_proxy_header(header(0x0, 0x00, {}));
    EXPECT_EQ(read.kind, ProxyHeader::Kind::LOCAL);
    EXPECT_EQ(read.length, 16U);
}

TEST(ProxyHeader, APartHeaderWaitsAndAnythingElseIsRefusedFromItsFirstBytes) {
    const std::vector<std::byte> whole = header(0x1, 0x11, inet());
    for (const std::size_t cut : {0U, 1U, 11U, 12U, 15U, 16U, 27U}) {
        EXPECT_EQ(read_proxy_header(std::span{whole}.first(cut)).kind, ProxyHeader::Kind::MORE)
            << cut;
    }
    const std::vector<std::byte> login{std::byte{48}, std::byte{0}, std::byte{0}, std::byte{0}};
    EXPECT_EQ(read_proxy_header(login).kind, ProxyHeader::Kind::BAD);
    const std::vector<std::byte> text{std::byte{'P'}, std::byte{'R'}, std::byte{'O'}};
    EXPECT_EQ(read_proxy_header(text).kind, ProxyHeader::Kind::BAD);
    for (const std::size_t at : {0U, 5U, 11U}) {
        std::vector<std::byte> other = whole;
        other[at] ^= std::byte{0x01};
        EXPECT_EQ(read_proxy_header(other).kind, ProxyHeader::Kind::BAD) << at;
    }
}

TEST(ProxyHeader, AnotherVersionCommandOrTransportOrAShortAddressIsRefused) {
    std::vector<std::byte> version = header(0x1, 0x11, inet());
    version[12] = std::byte{0x11};
    EXPECT_EQ(read_proxy_header(version).kind, ProxyHeader::Kind::BAD);
    EXPECT_EQ(read_proxy_header(header(0x2, 0x11, inet())).kind, ProxyHeader::Kind::BAD);
    EXPECT_EQ(read_proxy_header(header(0x1, 0x12, inet())).kind, ProxyHeader::Kind::BAD) << "UDP";
    EXPECT_EQ(read_proxy_header(header(0x1, 0x31, inet())).kind, ProxyHeader::Kind::BAD)
        << "a Unix socket";
    std::vector<std::uint8_t> short_address = inet();
    short_address.resize(11);
    EXPECT_EQ(read_proxy_header(header(0x1, 0x11, short_address)).kind, ProxyHeader::Kind::BAD);
    std::vector<std::uint8_t> short_inet6(35, 0);
    EXPECT_EQ(read_proxy_header(header(0x1, 0x21, short_inet6)).kind, ProxyHeader::Kind::BAD);
}

} // namespace
} // namespace oeme::gateway
