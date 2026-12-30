// SPDX-License-Identifier: Apache-2.0

#include "wire_fuzz_support.hpp"

#include "oeme/gateway/proxy_header.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <vector>

namespace {

using oeme::fuzz::broken;
using oeme::fuzz::Input;
using oeme::gateway::kMostProxyHeader;
using oeme::gateway::ProxyHeader;
using oeme::gateway::read_proxy_header;

constexpr const char* kTarget = "proxy_header_fuzz";

constexpr std::array<std::uint8_t, 12> kSignature{0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D,
                                                  0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A};

bool same(const ProxyHeader& a, const ProxyHeader& b) {
    return a.kind == b.kind && a.length == b.length && a.peer == b.peer;
}

void check(std::span<const std::byte> bytes) {
    const ProxyHeader read = read_proxy_header(bytes);
    switch (read.kind) {
    case ProxyHeader::Kind::LOCAL:
    case ProxyHeader::Kind::CLIENT: {
        if (read.length < 16 || read.length > bytes.size() || read.length > kMostProxyHeader) {
            broken(kTarget, "a header's length is outside what arrived or its limits");
        }
        if (!same(read_proxy_header(bytes.first(read.length)), read)) {
            broken(kTarget, "the bytes after a header changed how it reads");
        }
        for (const std::size_t cut :
             {std::size_t{0}, std::size_t{1}, std::size_t{11}, std::size_t{12}, std::size_t{15},
              std::size_t{16}, read.length / 2, read.length - 1}) {
            if (cut < read.length
                && read_proxy_header(bytes.first(cut)).kind != ProxyHeader::Kind::MORE) {
                broken(kTarget, "a prefix of a header is not MORE");
            }
        }
        break;
    }
    case ProxyHeader::Kind::MORE:
        if (read.length != 0 && (read.length <= bytes.size() || read.length > kMostProxyHeader)) {
            broken(kTarget, "MORE names a length that has arrived or cannot be");
        }
        break;
    case ProxyHeader::Kind::BAD:
        if (read.peer != oeme::gateway::PeerKey{} || read.length != 0) {
            broken(kTarget, "BAD carries a length or an address");
        }
        break;
    }
    bool bad = false;
    for (const std::size_t cut :
         {std::size_t{1}, std::size_t{4}, std::size_t{12}, std::size_t{13}, std::size_t{14},
          std::size_t{16}, std::size_t{17}, std::size_t{28}, std::size_t{52}}) {
        if (cut > bytes.size()) {
            break;
        }
        const bool now = read_proxy_header(bytes.first(cut)).kind == ProxyHeader::Kind::BAD;
        if (bad && !now) {
            broken(kTarget, "a longer input read as other than BAD after a shorter one was");
        }
        bad = now;
    }
    if (bad && read.kind != ProxyHeader::Kind::BAD) {
        broken(kTarget, "the whole input is not BAD although a prefix of it was");
    }
}

void well_formed(std::span<const std::byte> body) {
    Input in{body};
    std::vector<std::byte> header(kSignature.size());
    std::memcpy(header.data(), kSignature.data(), kSignature.size());
    const bool local = in.take(1) % 4 == 0;
    const bool inet6 = in.take(1) % 2 == 1;
    header.push_back(static_cast<std::byte>(local ? 0x20 : 0x21));
    header.push_back(static_cast<std::byte>(inet6 ? 0x21 : 0x11));
    const std::size_t addresses = inet6 ? 36 : 12;
    const std::size_t tlvs = in.take(1) % 64;
    const std::size_t length = addresses + tlvs;
    header.push_back(static_cast<std::byte>(length >> 8U));
    header.push_back(static_cast<std::byte>(length & 0xFFU));
    std::array<std::uint8_t, 36> address{};
    for (std::uint8_t& b : address) {
        b = static_cast<std::uint8_t>(in.take(1));
    }
    for (std::size_t i = 0; i < addresses; ++i) {
        header.push_back(static_cast<std::byte>(address[i]));
    }
    for (std::size_t i = 0; i < tlvs; ++i) {
        header.push_back(static_cast<std::byte>(in.take(1)));
    }
    const std::size_t header_bytes = header.size();
    const std::span<const std::byte> after = in.bytes(in.left());
    header.insert(header.end(), after.begin(), after.end());

    const ProxyHeader read = read_proxy_header(header);
    if (read.length != header_bytes) {
        broken(kTarget, "a well-formed header did not read whole");
    }
    if (local) {
        if (read.kind != ProxyHeader::Kind::LOCAL) {
            broken(kTarget, "a LOCAL header did not read as LOCAL");
        }
    } else {
        // An IPv6 address counts by its /64 prefix, an IPv4 one as it is.
        oeme::gateway::PeerKey peer{};
        if (inet6) {
            std::memcpy(&peer.bits, address.data(), sizeof(peer.bits));
            peer.v6 = true;
        } else {
            std::uint32_t v4 = 0;
            std::memcpy(&v4, address.data(), sizeof(v4));
            peer = oeme::gateway::ipv4_peer(v4);
        }
        if (read.kind != ProxyHeader::Kind::CLIENT || read.peer != peer) {
            broken(kTarget, "a client's header did not give back the client's address");
        }
    }
    check(header);
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    const std::span<const std::byte> body{reinterpret_cast<const std::byte*>(data) + 1, size - 1};
    if (data[0] % 2 == 0) {
        check(body);
    } else {
        well_formed(body);
    }
    return 0;
}
