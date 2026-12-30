// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/platform.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <random>
#include <string_view>

namespace oeme::core {
namespace {

struct alignas(platform::kCacheLine) Line {
    std::array<std::uint64_t, 8> words{};
};

Line random_line(std::mt19937_64& rng) {
    Line line;
    for (auto& word : line.words) {
        word =
            (std::uint64_t{static_cast<std::uint32_t>(rng() % 4)} << 32) | (rng() & 0xFFFF'FFFFU);
    }
    return line;
}

template <unsigned N>
void expect_vector_matches_portable(unsigned (*vector)(const std::uint64_t*, std::uint32_t)) {
    std::mt19937_64 rng{N};
    for (int round = 0; round < 20'000; ++round) {
        const Line line = random_line(rng);
        const auto value = static_cast<std::uint32_t>(rng() % 5);
        ASSERT_EQ(vector(line.words.data(), value),
                  platform::portable::high_halves_equal<N>(line.words.data(), value))
            << "round " << round;
    }
}

TEST(Platform, HighHalvesPortableCountsOnlyTheFirstNWords) {
    Line line;
    for (std::size_t i = 0; i < 8; ++i) {
        line.words[i] = (std::uint64_t{7} << 32) | i;
    }
    EXPECT_EQ(platform::portable::high_halves_equal<7>(line.words.data(), 7), 0x7FU);
    EXPECT_EQ(platform::portable::high_halves_equal<8>(line.words.data(), 7), 0xFFU);
    EXPECT_EQ(platform::portable::high_halves_equal<7>(line.words.data(), 0), 0U);
    line.words[2] = std::uint64_t{9} << 32;
    line.words[6] = (std::uint64_t{9} << 32) | 0xFFFF'FFFFU;
    EXPECT_EQ(platform::portable::high_halves_equal<7>(line.words.data(), 9), 0b100'0100U);
}

TEST(Platform, TheBuildsHighHalvesAreThePortableOnes) {
    expect_vector_matches_portable<7>(&platform::high_halves_equal<7>);
    expect_vector_matches_portable<8>(&platform::high_halves_equal<8>);
}

TEST(Platform, Avx512HighHalvesAreThePortableOnes) {
#if OEME_PLATFORM_X86
    if (!__builtin_cpu_supports("avx512f")) {
        GTEST_SKIP() << "no AVX-512 on this processor";
    }
    expect_vector_matches_portable<7>(&platform::x86::high_halves_equal<7>);
    expect_vector_matches_portable<8>(&platform::x86::high_halves_equal<8>);
    expect_vector_matches_portable<1>(&platform::x86::high_halves_equal<1>);
#else
    GTEST_SKIP() << "not x86-64";
#endif
}

TEST(Platform, BytesEitherPortable) {
    std::array<std::uint8_t, 16> bytes{};
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        bytes[i] = static_cast<std::uint8_t>(i % 4);
    }
    bytes[15] = 0xFF;
    EXPECT_EQ(platform::portable::bytes_equal_either16(bytes.data(), 1, 0xFF), 0x8000U | 0x2222U);
    EXPECT_EQ(platform::portable::bytes_equal_either16(bytes.data(), 9, 9), 0U);
    EXPECT_EQ(platform::portable::bytes_equal_either16(bytes.data(), 2, 2), 0x4444U);
}

TEST(Platform, VectorBytesEitherAreThePortableOnes) {
    std::mt19937_64 rng{16};
    std::array<std::uint8_t, 17> bytes{};
    for (int round = 0; round < 20'000; ++round) {
        for (auto& b : bytes) {
            b = static_cast<std::uint8_t>(rng() % 3 == 0 ? 0xFF : rng() % 6);
        }
        const auto a = static_cast<std::uint8_t>(rng() % 7);
        const std::uint8_t* at = bytes.data() + (round & 1);
        const std::uint32_t expected = platform::portable::bytes_equal_either16(at, a, 0xFF);
        ASSERT_EQ(platform::bytes_equal_either16(at, a, 0xFF), expected) << "round " << round;
#if OEME_PLATFORM_X86
        ASSERT_EQ(platform::x86::bytes_equal_either16(at, a, 0xFF), expected) << "round " << round;
#endif
    }
}

TEST(Platform, LowSevenEitherOrTopPicksAnR1ShardsNotes) {
    // Shard notes: 0x7F every shard, 0x7E none, else the shard; the top bit starts a group.
    std::array<std::uint8_t, 16> bytes{};
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        bytes[i] = static_cast<std::uint8_t>(i % 4); // shards 0-3
    }
    bytes[2] = 0x7E; // nobody's
    bytes[3] = 0x7E | 0x80; // nobody's, but a group starts
    bytes[5] = 0x7F; // everybody's
    bytes[9] = 0x01 | 0x80; // shard 1's, and a group starts
    EXPECT_EQ(platform::portable::bytes_low7_either_or_top16(bytes.data(), 1, 0x7F),
              (1U << 1) | (1U << 3) | (1U << 5) | (1U << 9) | (1U << 13));
    EXPECT_EQ(platform::portable::bytes_low7_either_or_top16(bytes.data(), 2, 0x7F),
              (1U << 3) | (1U << 5) | (1U << 6) | (1U << 9) | (1U << 10) | (1U << 14));
}

TEST(Platform, VectorLowSevenEitherOrTopAreThePortableOnes) {
    std::mt19937_64 rng{162};
    std::array<std::uint8_t, 17> bytes{};
    for (int round = 0; round < 20'000; ++round) {
        for (auto& b : bytes) {
            b = static_cast<std::uint8_t>(rng() % 5 == 0 ? 0x7F : rng() % 4);
            b = static_cast<std::uint8_t>(b | (rng() % 7 == 0 ? 0x80U : 0U));
        }
        const auto a = static_cast<std::uint8_t>(rng() % 5);
        const std::uint8_t* at = bytes.data() + (round & 1);
        const std::uint32_t expected = platform::portable::bytes_low7_either_or_top16(at, a, 0x7F);
        ASSERT_EQ(platform::bytes_low7_either_or_top16(at, a, 0x7F), expected) << "round " << round;
#if OEME_PLATFORM_X86
        ASSERT_EQ(platform::x86::bytes_low7_either_or_top16(at, a, 0x7F), expected)
            << "round " << round;
#endif
    }
}

TEST(Platform, PickIsTheConditionalOperator) {
    EXPECT_EQ(platform::pick(true, 7U, 9U), 7U);
    EXPECT_EQ(platform::pick(false, 7U, 9U), 9U);
    EXPECT_EQ(platform::pick(true, std::uint64_t{0xFFFF'FFFF'FFFF'FFFFULL}, std::uint64_t{0}),
              0xFFFF'FFFF'FFFF'FFFFULL);
    EXPECT_EQ(platform::pick(false, std::uint8_t{1}, std::uint8_t{0xFE}), 0xFE);
    const int values[2] = {1, 2};
    EXPECT_EQ(platform::pick(true, &values[0], &values[1]), &values[0]);
    EXPECT_EQ(platform::pick(false, &values[0], &values[1]), &values[1]);
    EXPECT_EQ(platform::pick(false, static_cast<const int*>(nullptr), &values[1]), &values[1]);
}

TEST(Platform, TicksGoForwardAndTheChoiceIsNamed) {
    const std::uint64_t first = platform::ticks();
    std::uint64_t last = first;
    for (int i = 0; i < 1000; ++i) {
        const std::uint64_t now = platform::ticks();
        ASSERT_GE(now, last);
        last = now;
    }
    EXPECT_GT(last, first);
    EXPECT_NE(std::string_view{platform::description()}, "");
    Line line;
    platform::prefetch_read(&line);
    platform::prefetch_write(&line);
}

} // namespace
} // namespace oeme::core
