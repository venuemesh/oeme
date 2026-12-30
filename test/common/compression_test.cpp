// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/compression.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <random>
#include <span>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

std::vector<std::byte> repetitive(std::size_t size) {
    const std::string pattern = "PLACE_ORDER uid=100 symbol=241 price=1000 size=4; ";
    std::vector<std::byte> out;
    out.reserve(size);
    while (out.size() < size) {
        out.push_back(static_cast<std::byte>(pattern[out.size() % pattern.size()]));
    }
    return out;
}

std::vector<std::byte> noise(std::size_t size, std::uint64_t seed) {
    std::mt19937_64 rng{seed};
    std::vector<std::byte> out;
    out.reserve(size);
    while (out.size() < size) {
        const std::uint64_t word = rng();
        for (int i = 0; i < 8 && out.size() < size; ++i) {
            out.push_back(static_cast<std::byte>((word >> (i * 8)) & 0xFFU));
        }
    }
    return out;
}

class Compression : public ::testing::TestWithParam<CompressionLevel> {};

TEST_P(Compression, WhatWentInComesBackOut) {
    for (const std::size_t size : {1U, 2U, 63U, 64U, 1'000U, 65'536U, 300'000U}) {
        const std::vector<std::byte> input = repetitive(size);
        const std::vector<std::byte> packed = compress_block(input, GetParam());
        ASSERT_FALSE(packed.empty()) << "refused an input of " << size << " bytes";

        const auto back = decompress_block(packed, input.size());
        ASSERT_TRUE(back.has_value()) << size;
        EXPECT_EQ(*back, input) << size;
    }
}

TEST_P(Compression, IncompressibleDataStillSurvives) {
    const std::vector<std::byte> input = noise(100'000, 0xC0FFEE);
    const std::vector<std::byte> packed = compress_block(input, GetParam());
    ASSERT_FALSE(packed.empty());

    const auto back = decompress_block(packed, input.size());
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(*back, input);
}

TEST_P(Compression, TheBytesActuallyGetSmaller) {
    const std::vector<std::byte> input = repetitive(64'000);
    const std::vector<std::byte> packed = compress_block(input, GetParam());

    ASSERT_FALSE(packed.empty());
    EXPECT_LT(packed.size(), input.size() / 4)
        << "repetitive input barely compressed: " << packed.size() << " from " << input.size();
}

TEST_P(Compression, NothingSurvivesTheRoundTripToo) {
    const std::vector<std::byte> packed = compress_block({}, GetParam());
    const auto back = decompress_block(packed, 0);
    ASSERT_TRUE(back.has_value());
    EXPECT_TRUE(back->empty());
}

TEST_P(Compression, TheBoundIsOne) {
    for (const std::size_t size : {0U, 1U, 1'000U, 100'000U}) {
        const std::vector<std::byte> input = noise(size, 7);
        const std::vector<std::byte> packed = compress_block(input, GetParam());
        EXPECT_LE(packed.size(), compress_bound(size)) << size;
    }
}

TEST_P(Compression, ATamperedBlockIsRefused) {
    const std::vector<std::byte> input = repetitive(4'000);
    std::vector<std::byte> packed = compress_block(input, GetParam());
    ASSERT_GT(packed.size(), 16U);

    int refused = 0;
    for (std::size_t at = 0; at < packed.size(); at += 7) {
        std::vector<std::byte> tampered = packed;
        tampered[at] = static_cast<std::byte>(static_cast<std::uint8_t>(tampered[at]) ^ 0xFFU);

        const auto back = decompress_block(tampered, input.size());
        if (!back.has_value()) {
            ++refused;
        } else {
            EXPECT_NE(*back, input) << "corruption at " << at << " decompressed to the original";
        }
    }
    EXPECT_GT(refused, 0) << "no corruption was refused at all";
}

TEST_P(Compression, ATruncatedBlockIsRefused) {
    const std::vector<std::byte> input = repetitive(4'000);
    const std::vector<std::byte> packed = compress_block(input, GetParam());
    ASSERT_GT(packed.size(), 8U);

    for (const std::size_t keep : {packed.size() - 1, packed.size() / 2, std::size_t{1}}) {
        const std::span<const std::byte> cut{packed.data(), keep};
        EXPECT_FALSE(decompress_block(cut, input.size()).has_value()) << "kept " << keep;
    }
}

TEST_P(Compression, ALengthTheBlockDoesNotFillIsRefused) {
    const std::vector<std::byte> input = repetitive(4'000);
    const std::vector<std::byte> packed = compress_block(input, GetParam());

    EXPECT_FALSE(decompress_block(packed, input.size() + 1).has_value());
    EXPECT_FALSE(decompress_block(packed, input.size() - 1).has_value());
    EXPECT_FALSE(decompress_block(packed, 0).has_value());
}

TEST_P(Compression, IntoABufferOfItsOwnOnlyAWholeFill) {
    const std::vector<std::byte> input = repetitive(4'000);
    const std::vector<std::byte> packed = compress_block(input, GetParam());
    std::vector<std::byte> out(input.size() + 1);

    EXPECT_TRUE(decompress_block_into(packed, std::span{out}.first(input.size())));
    EXPECT_TRUE(std::equal(input.begin(), input.end(), out.begin()));
    EXPECT_FALSE(decompress_block_into(packed, out));
    EXPECT_FALSE(decompress_block_into(packed, std::span{out}.first(input.size() - 1)));
    EXPECT_FALSE(decompress_block_into(std::span{packed}.first(packed.size() / 2),
                                       std::span{out}.first(input.size())));
    EXPECT_FALSE(decompress_block_into({}, std::span{out}.first(input.size())));
    EXPECT_FALSE(decompress_block_into(packed, {}));
}

INSTANTIATE_TEST_SUITE_P(Levels,
                         Compression,
                         ::testing::Values(CompressionLevel::FAST, CompressionLevel::HIGH),
                         // Not `info`: the macro names its own parameter that.
                         [](const auto& level) {
                             return level.param == CompressionLevel::FAST ? "Fast" : "High";
                         });

TEST(Compression, NothingCompressesToNothing) {
    const auto back = decompress_block({}, 0);
    ASSERT_TRUE(back.has_value());
    EXPECT_TRUE(back->empty());

    const std::vector<std::byte> stray{std::byte{1}, std::byte{2}};
    EXPECT_FALSE(decompress_block(stray, 0).has_value());
}

TEST(Compression, TheHighCompressorEarnsItsName) {
    const std::vector<std::byte> input = repetitive(200'000);

    const std::vector<std::byte> fast = compress_block(input, CompressionLevel::FAST);
    const std::vector<std::byte> high = compress_block(input, CompressionLevel::HIGH);

    ASSERT_FALSE(fast.empty());
    ASSERT_FALSE(high.empty());

    EXPECT_LT(high.size(), fast.size()) << high.size() << " against " << fast.size();

    EXPECT_EQ(*decompress_block(fast, input.size()), input);
    EXPECT_EQ(*decompress_block(high, input.size()), input);
}

TEST(Compression, EitherLevelReadsTheOther) {
    const std::vector<std::byte> input = repetitive(10'000);

    for (const CompressionLevel level : {CompressionLevel::FAST, CompressionLevel::HIGH}) {
        const std::vector<std::byte> packed = compress_block(input, level);
        const auto back = decompress_block(packed, input.size());
        ASSERT_TRUE(back.has_value());
        EXPECT_EQ(*back, input);
    }
}

TEST(Compression, AKeptStateCompressesExactlyAsAFreshOne) {
    FastCompressor compressor;
    std::uint32_t state = 7;
    for (const std::size_t size : {1U, 100U, 4'096U, 70'000U, 3U, 20'000U}) {
        std::vector<std::byte> input(size);
        for (std::size_t i = 0; i < size; ++i) {
            state = state * 1'103'515'245U + 12'345U;
            input[i] = static_cast<std::byte>(i % 97 < 60 ? i % 13 : state >> 24);
        }
        const std::vector<std::byte> fresh = compress_block(input, CompressionLevel::FAST);
        std::vector<std::byte> out(compress_bound(size));
        const std::size_t written = compressor.compress(input, out);
        ASSERT_EQ(written, fresh.size()) << size;
        out.resize(written);
        EXPECT_EQ(out, fresh) << size;

        std::vector<std::byte> small(written + 64, std::byte{0x5A});
        if (written > 1) {
            EXPECT_EQ(compressor.compress(input, std::span{small}.first(written - 1)), 0U) << size;
            for (std::size_t i = written - 1; i < small.size(); ++i) {
                ASSERT_EQ(small[i], std::byte{0x5A}) << "written past the room given, " << size;
            }
        }
    }
    EXPECT_EQ(compressor.compress({}, std::span<std::byte>{}), 0U);
}

} // namespace
} // namespace oeme::core
