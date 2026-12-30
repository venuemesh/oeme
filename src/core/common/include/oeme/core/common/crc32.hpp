// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace oeme::core {

namespace detail {

[[nodiscard]] constexpr std::array<std::uint32_t, 256> make_crc32_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t value = i;
        for (int bit = 0; bit < 8; ++bit) {
            value = (value & 1U) != 0 ? 0xEDB8'8320U ^ (value >> 1) : value >> 1;
        }
        table[i] = value;
    }
    return table;
}

inline constexpr std::array<std::uint32_t, 256> kCrc32Table = make_crc32_table();

/// Slicing by 8: table k gives a byte's contribution k bytes further back.
[[nodiscard]] constexpr std::array<std::array<std::uint32_t, 256>, 8> make_crc32_slices() noexcept {
    std::array<std::array<std::uint32_t, 256>, 8> slices{};
    slices[0] = kCrc32Table;
    for (std::size_t k = 1; k < 8; ++k) {
        for (std::size_t i = 0; i < 256; ++i) {
            const std::uint32_t before = slices[k - 1][i];
            slices[k][i] = (before >> 8) ^ kCrc32Table[before & 0xFFU];
        }
    }
    return slices;
}

inline constexpr std::array<std::array<std::uint32_t, 256>, 8> kCrc32Slices = make_crc32_slices();

/// A byte at a time, for constant expressions and as the reference for the sliced form.
[[nodiscard]] constexpr std::uint32_t crc32_bytewise(std::span<const std::byte> data,
                                                     std::uint32_t seed = 0) noexcept {
    std::uint32_t crc = ~seed;
    for (const std::byte byte : data) {
        crc = kCrc32Table[(crc ^ static_cast<std::uint32_t>(byte)) & 0xFFU] ^ (crc >> 8);
    }
    return ~crc;
}

} // namespace detail

[[nodiscard]] constexpr std::uint32_t crc32(std::span<const std::byte> data,
                                            std::uint32_t seed = 0) noexcept {
    if consteval {
        return detail::crc32_bytewise(data, seed);
    } else {
        if constexpr (std::endian::native != std::endian::little) {
            return detail::crc32_bytewise(data, seed);
        } else {
            const auto& t = detail::kCrc32Slices;
            std::uint32_t crc = ~seed;
            const std::byte* at = data.data();
            std::size_t left = data.size();
            while (left >= 8) {
                std::uint32_t low = 0;
                std::uint32_t high = 0;
                std::memcpy(&low, at, 4);
                std::memcpy(&high, at + 4, 4);
                low ^= crc;
                crc = t[7][low & 0xFFU] ^ t[6][(low >> 8) & 0xFFU] ^ t[5][(low >> 16) & 0xFFU]
                      ^ t[4][low >> 24] ^ t[3][high & 0xFFU] ^ t[2][(high >> 8) & 0xFFU]
                      ^ t[1][(high >> 16) & 0xFFU] ^ t[0][high >> 24];
                at += 8;
                left -= 8;
            }
            for (; left > 0; --left, ++at) {
                crc = t[0][(crc ^ static_cast<std::uint32_t>(*at)) & 0xFFU] ^ (crc >> 8);
            }
            return ~crc;
        }
    }
}

} // namespace oeme::core
