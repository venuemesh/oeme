// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <span>

namespace oeme::core {

/// Hand-written: the login and peer HMACs are all the node's cryptography; TLS is a terminator's.
class Sha256 {
public:
    static constexpr std::size_t kDigestBytes = 32;
    static constexpr std::size_t kBlockBytes = 64;
    using Digest = std::array<std::byte, kDigestBytes>;

    Sha256() noexcept;
    void update(std::span<const std::byte> data) noexcept;
    [[nodiscard]] Digest finish() noexcept;

    [[nodiscard]] static Digest of(std::span<const std::byte> data) noexcept;

private:
    void block(const std::byte* data) noexcept;

    std::array<std::uint32_t, 8> state_;
    std::array<std::byte, kBlockBytes> pending_{};
    std::size_t pending_bytes_ = 0;
    std::uint64_t total_bytes_ = 0;
};

[[nodiscard]] Sha256::Digest hmac_sha256(
    std::span<const std::byte> key,
    std::initializer_list<std::span<const std::byte>> parts) noexcept;

/// Whether two digests are equal, in a time that does not depend on where they differ.
[[nodiscard]] bool same_digest(std::span<const std::byte> a, std::span<const std::byte> b) noexcept;

} // namespace oeme::core
