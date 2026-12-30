// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/sha256.hpp"

#include <algorithm>
#include <bit>
#include <cstring>

namespace oeme::core {

namespace {

constexpr std::array<std::uint32_t, 64> kRound{
    0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U, 0x3956c25bU, 0x59f111f1U, 0x923f82a4U,
    0xab1c5ed5U, 0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U, 0x72be5d74U, 0x80deb1feU,
    0x9bdc06a7U, 0xc19bf174U, 0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU, 0x2de92c6fU,
    0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU, 0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U,
    0xc6e00bf3U, 0xd5a79147U, 0x06ca6351U, 0x14292967U, 0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU,
    0x53380d13U, 0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U, 0xa2bfe8a1U, 0xa81a664bU,
    0xc24b8b70U, 0xc76c51a3U, 0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U, 0x19a4c116U,
    0x1e376c08U, 0x2748774cU, 0x34b0bcb5U, 0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU, 0x682e6ff3U,
    0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U, 0x90befffaU, 0xa4506cebU, 0xbef9a3f7U,
    0xc67178f2U};

std::uint32_t big_endian(const std::byte* at) noexcept {
    return (std::to_integer<std::uint32_t>(at[0]) << 24)
           | (std::to_integer<std::uint32_t>(at[1]) << 16)
           | (std::to_integer<std::uint32_t>(at[2]) << 8) | std::to_integer<std::uint32_t>(at[3]);
}

} // namespace

Sha256::Sha256() noexcept
    : state_{0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
             0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U} {}

void Sha256::block(const std::byte* data) noexcept {
    std::array<std::uint32_t, 64> w{};
    for (std::size_t i = 0; i < 16; ++i) {
        w[i] = big_endian(data + 4 * i);
    }
    for (std::size_t i = 16; i < 64; ++i) {
        const std::uint32_t s0 =
            std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
        const std::uint32_t s1 =
            std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    std::uint32_t a = state_[0];
    std::uint32_t b = state_[1];
    std::uint32_t c = state_[2];
    std::uint32_t d = state_[3];
    std::uint32_t e = state_[4];
    std::uint32_t f = state_[5];
    std::uint32_t g = state_[6];
    std::uint32_t h = state_[7];
    for (std::size_t i = 0; i < 64; ++i) {
        const std::uint32_t s1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
        const std::uint32_t choose = (e & f) ^ (~e & g);
        const std::uint32_t t1 = h + s1 + choose + kRound[i] + w[i];
        const std::uint32_t s0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
        const std::uint32_t majority = (a & b) ^ (a & c) ^ (b & c);
        const std::uint32_t t2 = s0 + majority;
        h = g;
        g = f;
        f = e;
        e = d + t1;
        d = c;
        c = b;
        b = a;
        a = t1 + t2;
    }
    state_[0] += a;
    state_[1] += b;
    state_[2] += c;
    state_[3] += d;
    state_[4] += e;
    state_[5] += f;
    state_[6] += g;
    state_[7] += h;
}

void Sha256::update(std::span<const std::byte> data) noexcept {
    if (data.empty()) {
        return; // an empty span may hold no pointer, which memcpy may not be given
    }
    total_bytes_ += data.size();
    std::size_t at = 0;
    if (pending_bytes_ > 0) {
        const std::size_t take = std::min(kBlockBytes - pending_bytes_, data.size());
        std::memcpy(pending_.data() + pending_bytes_, data.data(), take);
        pending_bytes_ += take;
        at = take;
        if (pending_bytes_ < kBlockBytes) {
            return;
        }
        block(pending_.data());
        pending_bytes_ = 0;
    }
    for (; at + kBlockBytes <= data.size(); at += kBlockBytes) {
        block(data.data() + at);
    }
    if (at < data.size()) {
        std::memcpy(pending_.data(), data.data() + at, data.size() - at);
        pending_bytes_ = data.size() - at;
    }
}

Sha256::Digest Sha256::finish() noexcept {
    const std::uint64_t bits = total_bytes_ * 8;
    const std::byte one{0x80};
    update(std::span{&one, 1});
    const std::byte zero{0};
    while (pending_bytes_ != kBlockBytes - 8) {
        update(std::span{&zero, 1});
    }
    std::array<std::byte, 8> length{};
    for (std::size_t i = 0; i < 8; ++i) {
        length[i] = static_cast<std::byte>(bits >> (56 - 8 * i));
    }
    update(length);
    Digest out{};
    for (std::size_t i = 0; i < 8; ++i) {
        for (std::size_t j = 0; j < 4; ++j) {
            out[4 * i + j] = static_cast<std::byte>(state_[i] >> (24 - 8 * j));
        }
    }
    return out;
}

Sha256::Digest Sha256::of(std::span<const std::byte> data) noexcept {
    Sha256 hash;
    hash.update(data);
    return hash.finish();
}

Sha256::Digest hmac_sha256(std::span<const std::byte> key,
                           std::initializer_list<std::span<const std::byte>> parts) noexcept {
    std::array<std::byte, Sha256::kBlockBytes> padded{};
    if (key.size() > Sha256::kBlockBytes) {
        const Sha256::Digest short_key = Sha256::of(key);
        std::memcpy(padded.data(), short_key.data(), short_key.size());
    } else if (!key.empty()) {
        std::memcpy(padded.data(), key.data(), key.size());
    }
    std::array<std::byte, Sha256::kBlockBytes> inner_pad{};
    std::array<std::byte, Sha256::kBlockBytes> outer_pad{};
    for (std::size_t i = 0; i < padded.size(); ++i) {
        inner_pad[i] = padded[i] ^ std::byte{0x36};
        outer_pad[i] = padded[i] ^ std::byte{0x5c};
    }
    Sha256 inner;
    inner.update(inner_pad);
    for (const std::span<const std::byte> part : parts) {
        inner.update(part);
    }
    const Sha256::Digest inner_digest = inner.finish();
    Sha256 outer;
    outer.update(outer_pad);
    outer.update(inner_digest);
    return outer.finish();
}

bool same_digest(std::span<const std::byte> a, std::span<const std::byte> b) noexcept {
    if (a.size() != b.size()) {
        return false;
    }
    std::byte differ{0};
    for (std::size_t i = 0; i < a.size(); ++i) {
        differ |= a[i] ^ b[i];
    }
    return differ == std::byte{0};
}

} // namespace oeme::core
