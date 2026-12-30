// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/bytes.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <utility>
#include <vector>

namespace oeme::core {
namespace {

std::vector<std::byte> bytes(std::initializer_list<unsigned> values) {
    std::vector<std::byte> out;
    for (const unsigned value : values) {
        out.push_back(static_cast<std::byte>(value));
    }
    return out;
}

TEST(BytesWriter, WritesBigEndianFieldsAsBefore) {
    BytesWriter out;
    out.write_i8(-2);
    out.write_i32(0x01020304);
    out.write_i32(-2);
    out.write_i64(0x0102030405060708);
    out.write_i64(-2);
    out.write_i32(std::numeric_limits<std::int32_t>::min());
    out.write_i64(std::numeric_limits<std::int64_t>::max());
    EXPECT_EQ(out.size(), 1U + 4U + 4U + 8U + 8U + 4U + 8U);
    EXPECT_EQ(out.bytes(),
              bytes({0xFE, // i8 -2
                     0x01, 0x02, 0x03, 0x04, // i32
                     0xFF, 0xFF, 0xFF, 0xFE, // i32 -2
                     0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, // i64
                     0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE, // i64 -2
                     0x80, 0x00, 0x00, 0x00, // i32 min
                     0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF})); // i64 max

    BytesReader in{out.bytes()};
    EXPECT_EQ(in.read_i8(), std::int8_t{-2});
    EXPECT_EQ(in.read_i32(), 0x01020304);
    EXPECT_EQ(in.read_i32(), -2);
    EXPECT_EQ(in.read_i64(), std::int64_t{0x0102030405060708});
    EXPECT_EQ(in.read_i64(), std::int64_t{-2});
    EXPECT_EQ(in.read_i32(), std::numeric_limits<std::int32_t>::min());
    EXPECT_EQ(in.read_i64(), std::numeric_limits<std::int64_t>::max());
    EXPECT_TRUE(in.exhausted());
}

TEST(BytesWriter, ManyFieldsGrowTheBufferAndKeepEveryOne) {
    BytesWriter out;
    for (std::int32_t i = 0; i < 10'000; ++i) {
        out.write_i32(i - 5'000);
        out.write_i64(std::int64_t{i} * -1'000'003);
    }
    ASSERT_EQ(out.size(), 10'000U * 12U);
    BytesReader in{out.bytes()};
    for (std::int32_t i = 0; i < 10'000; ++i) {
        ASSERT_EQ(in.read_i32(), i - 5'000) << i;
        ASSERT_EQ(in.read_i64(), std::int64_t{i} * -1'000'003) << i;
    }
    EXPECT_TRUE(in.exhausted());
}

TEST(BytesWriter, PatchI32OverwritesACountInPlace) {
    BytesWriter out;
    out.write_i8(7);
    const std::size_t count_at = out.size();
    out.write_i32(0);
    out.write_i64(-1);
    out.write_i64(42);
    out.patch_i32(count_at, 2);
    EXPECT_EQ(out.size(), 1U + 4U + 8U + 8U) << "a patch writes no more bytes";
    BytesReader in{out.bytes()};
    EXPECT_EQ(in.read_i8(), std::int8_t{7});
    EXPECT_EQ(in.read_i32(), 2);
    EXPECT_EQ(in.read_i64(), std::int64_t{-1}) << "what follows the count is untouched";
    EXPECT_EQ(in.read_i64(), std::int64_t{42});

    out.patch_i32(count_at, -3);
    BytesWriter direct;
    direct.write_i8(7);
    direct.write_i32(-3);
    direct.write_i64(-1);
    direct.write_i64(42);
    EXPECT_EQ(out.bytes(), direct.bytes());

    BytesWriter edges;
    edges.write_i32(0);
    edges.write_i32(0);
    edges.patch_i32(0, 0x0A0B0C0D);
    edges.patch_i32(4, std::numeric_limits<std::int32_t>::min());
    EXPECT_EQ(edges.bytes(), bytes({0x0A, 0x0B, 0x0C, 0x0D, 0x80, 0x00, 0x00, 0x00}));
}

TEST(BytesWriter, AGivenBufferIsEmptiedAndItsMemoryKept) {
    std::vector<std::byte> last(10'000, std::byte{0x5A});
    const std::size_t capacity = last.capacity();
    const std::byte* const memory = last.data();

    BytesWriter out{std::move(last)};
    EXPECT_EQ(out.size(), 0U) << "nothing of the last snapshot is left in it";
    EXPECT_GE(out.bytes().capacity(), capacity) << "its memory is kept";
    out.write_i32(0x11223344);
    out.write_i64(-1);
    EXPECT_EQ(out.bytes(),
              bytes({0x11, 0x22, 0x33, 0x44, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}));
    EXPECT_EQ(out.bytes().data(), memory) << "written into the memory handed over";

    std::vector<std::byte> taken = out.take();
    EXPECT_EQ(taken.size(), 12U);
    BytesWriter next{std::move(taken)};
    EXPECT_EQ(next.size(), 0U);
    EXPECT_EQ(next.bytes().data(), memory);
    next.write_i8(1);
    EXPECT_EQ(next.bytes(), bytes({0x01}));

    BytesWriter fresh{std::vector<std::byte>{}};
    fresh.write_i32(5);
    EXPECT_EQ(fresh.bytes(), bytes({0x00, 0x00, 0x00, 0x05}));
}

} // namespace
} // namespace oeme::core
