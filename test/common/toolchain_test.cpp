// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/build_info.hpp"
#include "oeme/core/common/release.hpp"

#include <gtest/gtest.h>

#include <bit>
#include <cstdint>
#include <expected>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

namespace {

using oeme::core::build_info;

TEST(Toolchain, StandardIsCpp23) {
    // 202302L is C++23.
    EXPECT_GE(build_info().cpp_standard, 202302L);
}

TEST(Toolchain, ByteswapIsAvailable) {
    static_assert(std::byteswap(std::uint32_t{0x01020304U}) == 0x04030201U);
    static_assert(std::byteswap(std::uint16_t{0x00FFU}) == 0xFF00U);
    EXPECT_EQ(std::byteswap(std::uint64_t{1}), std::uint64_t{1} << 56U);
}

TEST(Toolchain, ExpectedIsAvailable) {
    const auto parse = [](std::string_view text) -> std::expected<int, std::string_view> {
        if (text == "7") {
            return 7;
        }
        return std::unexpected{"not a seven"};
    };

    EXPECT_TRUE(parse("7").has_value());
    EXPECT_EQ(parse("7").value(), 7);
    EXPECT_FALSE(parse("8").has_value());
    EXPECT_EQ(parse("8").error(), "not a seven");
}

TEST(Toolchain, AssumeIsAvailable) {
    const auto clamp_known_positive = [](int value) noexcept {
        [[assume(value > 0)]];
        return value * 2;
    };

    EXPECT_EQ(clamp_known_positive(21), 42);
}

struct Slab {
    int value = 5;

    template <typename Self>
    [[nodiscard]] auto&& get(this Self&& self) noexcept {
        return std::forward<Self>(self).value;
    }
};

TEST(Toolchain, DeducingThisIsAvailable) {
    Slab slab{};
    EXPECT_EQ(slab.get(), 5);

    slab.get() = 9;
    EXPECT_EQ(slab.value, 9);

    const Slab frozen{};
    static_assert(std::is_const_v<std::remove_reference_t<decltype(frozen.get())>>);
}

TEST(Toolchain, CoreIsBuiltWithoutRtti) {
    // build_info() is compiled with the core's -fno-rtti; this test binary has RTTI.
    EXPECT_FALSE(build_info().rtti)
        << "the core library was built with RTTI enabled; it must be built without";
}

TEST(Toolchain, EveryBuildHasEitherWrappingOrOverflowDetection) {
    // -fwrapv or the overflow sanitizer: unwatched overflow corrupts balances.
    const auto info = build_info();
    EXPECT_NE(info.wrapv, info.sanitizers)
        << "the core is built with " << (info.wrapv ? "both" : "neither")
        << " of -fwrapv and the sanitizers; exactly one is required";
}

// Folded to `true` where signed overflow is undefined; false for the largest value if it wraps.
[[gnu::noinline]] bool one_more_is_more(std::int64_t value) {
    return value + 1 > value;
}

// Only an optimised build folds the comparison, so only release configurations check it.
TEST(Toolchain, ATargetThatCompilesCoreCodeWrapsAsTheCoreDoes) {
    if (!build_info().wrapv) {
        GTEST_SKIP() << "no -fwrapv in this configuration (the sanitizers watch overflow instead)";
    }
    volatile std::int64_t largest = std::numeric_limits<std::int64_t>::max();
    EXPECT_FALSE(one_more_is_more(largest))
        << "this target's signed overflow does not wrap, while the core's does";
}

TEST(Toolchain, BuildInfoIsPopulated) {
    const auto info = build_info();
    EXPECT_FALSE(info.compiler.empty());
    EXPECT_FALSE(info.build_type.empty());

    std::cout << "[ BUILD    ] " << info.compiler << ", " << info.build_type << ", C++"
              << info.cpp_standard << ", lto=" << info.lto << ", asan=" << info.sanitizers
              << ", rtti=" << info.rtti << ", wrapv=" << info.wrapv << '\n';
}

TEST(Release, TheLineNamesTheProgramVersionAndCommit) {
    const oeme::core::ReleaseIdentity id = oeme::core::release_identity();
    EXPECT_FALSE(id.version.empty());
    EXPECT_FALSE(id.commit.empty()) << "a commit, or \"unknown\"";
    EXPECT_FALSE(id.compiler.empty());
    const std::string line = oeme::core::release_line("oeme-node");
    EXPECT_TRUE(line.starts_with("oeme-node " + std::string{id.version} + " (commit ")) << line;
    EXPECT_NE(line.find(std::string{id.commit}), std::string::npos) << line;
    std::cout << "[ RELEASE  ] " << line << '\n';
}

} // namespace
