// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
#define OEME_PLATFORM_X86 1
#include <immintrin.h>
#include <x86intrin.h>
#else
#define OEME_PLATFORM_X86 0
#include <chrono>
#endif

namespace oeme::core::platform {

inline constexpr std::size_t kCacheLine = 64;

inline void prefetch_read(const void* p) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    __builtin_prefetch(p, 0, 3);
#else
    static_cast<void>(p);
#endif
}

inline void prefetch_write(const void* p) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    __builtin_prefetch(p, 1, 3);
#else
    static_cast<void>(p);
#endif
}

/// The TSC on x86-64, steady-clock ns elsewhere: the caller calibrates.
[[nodiscard]] inline std::uint64_t ticks() noexcept {
#if OEME_PLATFORM_X86
    return __rdtsc();
#else
    return static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
#endif
}

/// `c ? a : b` by masks, never a branch, for a choice the processor cannot predict.
template <class T>
[[nodiscard]] inline T pick(bool c, T a, T b) noexcept {
    if constexpr (std::is_pointer_v<T>) {
        return reinterpret_cast<T>(
            pick(c, reinterpret_cast<std::uintptr_t>(a), reinterpret_cast<std::uintptr_t>(b)));
    } else {
        static_assert(std::is_unsigned_v<T>);
        const T mask = static_cast<T>(T{0} - static_cast<T>(c));
        return static_cast<T>((a & mask) | (b & static_cast<T>(~mask)));
    }
}

namespace portable {

/// Bit i set when word i of the first N in `line` has `value` in its top 32 bits.
template <unsigned N>
[[nodiscard]] inline unsigned high_halves_equal(const std::uint64_t* line,
                                                std::uint32_t value) noexcept {
    static_assert(N <= 8);
    unsigned hits = 0;
    for (unsigned i = 0; i < N; ++i) {
        hits |= static_cast<unsigned>(static_cast<std::uint32_t>(line[i] >> 32) == value) << i;
    }
    return hits;
}

/// Bit i set when byte i of the 16 at `p` equals `a` or `b`.
[[nodiscard]] inline std::uint32_t bytes_equal_either16(const std::uint8_t* p,
                                                        std::uint8_t a,
                                                        std::uint8_t b) noexcept {
    std::uint32_t hits = 0;
    for (unsigned i = 0; i < 16; ++i) {
        hits |= static_cast<std::uint32_t>(p[i] == a || p[i] == b) << i;
    }
    return hits;
}

/// Bit i set when byte i of the 16 at `p` has `a` or `b` in its low seven bits, or its top bit set.
[[nodiscard]] inline std::uint32_t bytes_low7_either_or_top16(const std::uint8_t* p,
                                                              std::uint8_t a,
                                                              std::uint8_t b) noexcept {
    std::uint32_t hits = 0;
    for (unsigned i = 0; i < 16; ++i) {
        const auto low = static_cast<std::uint8_t>(p[i] & 0x7FU);
        hits |= static_cast<std::uint32_t>(low == a || low == b || (p[i] & 0x80U) != 0) << i;
    }
    return hits;
}

} // namespace portable

#if OEME_PLATFORM_X86
namespace x86 {

/// `line` is 64-byte aligned and all eight words are readable.
template <unsigned N>
[[gnu::target("avx512f")]] [[nodiscard]] inline unsigned high_halves_equal(
    const std::uint64_t* line,
    std::uint32_t value) noexcept {
    static_assert(N <= 8);
    const __m512i words = _mm512_load_si512(line);
    return static_cast<unsigned>(_mm512_mask_cmpeq_epi64_mask(static_cast<__mmask8>((1U << N) - 1U),
                                                              _mm512_srli_epi64(words, 32),
                                                              _mm512_set1_epi64(value)));
}

[[nodiscard]] inline std::uint32_t bytes_equal_either16(const std::uint8_t* p,
                                                        std::uint8_t a,
                                                        std::uint8_t b) noexcept {
    const __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    return static_cast<std::uint32_t>(_mm_movemask_epi8(
        _mm_or_si128(_mm_cmpeq_epi8(bytes, _mm_set1_epi8(static_cast<char>(a))),
                     _mm_cmpeq_epi8(bytes, _mm_set1_epi8(static_cast<char>(b))))));
}

/// The top bits are the bytes' own sign bits, which movemask picks up.
[[nodiscard]] inline std::uint32_t bytes_low7_either_or_top16(const std::uint8_t* p,
                                                              std::uint8_t a,
                                                              std::uint8_t b) noexcept {
    const __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    const __m128i low = _mm_and_si128(bytes, _mm_set1_epi8(0x7F));
    const __m128i either = _mm_or_si128(_mm_cmpeq_epi8(low, _mm_set1_epi8(static_cast<char>(a))),
                                        _mm_cmpeq_epi8(low, _mm_set1_epi8(static_cast<char>(b))));
    return static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_or_si128(either, bytes)));
}

} // namespace x86
#endif

#if defined(__AVX512F__) && OEME_PLATFORM_X86
inline constexpr bool kVectorHighHalves = true;
#else
inline constexpr bool kVectorHighHalves = false;
#endif
#if defined(__SSE2__) && OEME_PLATFORM_X86
inline constexpr bool kVectorBytes16 = true;
#else
inline constexpr bool kVectorBytes16 = false;
#endif

template <unsigned N>
[[nodiscard]] inline unsigned high_halves_equal(const std::uint64_t* line,
                                                std::uint32_t value) noexcept {
#if defined(__AVX512F__) && OEME_PLATFORM_X86
    return x86::high_halves_equal<N>(line, value);
#else
    return portable::high_halves_equal<N>(line, value);
#endif
}

[[nodiscard]] inline std::uint32_t bytes_equal_either16(const std::uint8_t* p,
                                                        std::uint8_t a,
                                                        std::uint8_t b) noexcept {
#if defined(__SSE2__) && OEME_PLATFORM_X86
    return x86::bytes_equal_either16(p, a, b);
#else
    return portable::bytes_equal_either16(p, a, b);
#endif
}

[[nodiscard]] inline std::uint32_t bytes_low7_either_or_top16(const std::uint8_t* p,
                                                              std::uint8_t a,
                                                              std::uint8_t b) noexcept {
#if defined(__SSE2__) && OEME_PLATFORM_X86
    return x86::bytes_low7_either_or_top16(p, a, b);
#else
    return portable::bytes_low7_either_or_top16(p, a, b);
#endif
}

[[nodiscard]] constexpr const char* description() noexcept {
#if !OEME_PLATFORM_X86
    return "portable";
#elif defined(__AVX512F__)
    return "x86-64, sse2 bytes, avx-512 tags";
#else
    return "x86-64, sse2 bytes, portable tags";
#endif
}

} // namespace oeme::core::platform
