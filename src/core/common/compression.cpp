// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/compression.hpp"

#include <limits>

// `LZ4_compress_fast_extState_fastReset` is visible only to static linking.
#define LZ4_STATIC_LINKING_ONLY
#include <lz4.h>
#include <lz4hc.h>

namespace oeme::core {

namespace {

// LZ4 expands at most 255 to one; the slack covers the fixed tail of a block.
constexpr std::size_t kMaxExpansion = 255;
constexpr std::size_t kExpansionSlack = 64;

} // namespace

std::size_t compress_bound(std::size_t input_size) noexcept {
    if (input_size > static_cast<std::size_t>(LZ4_MAX_INPUT_SIZE)) {
        return 0;
    }
    return static_cast<std::size_t>(LZ4_compressBound(static_cast<int>(input_size)));
}

FastCompressor::FastCompressor()
    : state_{std::make_unique<std::byte[]>(static_cast<std::size_t>(LZ4_sizeofState()))} {
    // Initialised once: `_fastReset` relies on the state a previous call left.
    static_cast<void>(LZ4_initStream(state_.get(), static_cast<std::size_t>(LZ4_sizeofState())));
}

std::size_t FastCompressor::compress(std::span<const std::byte> input,
                                     std::span<std::byte> out) noexcept {
    if (input.empty() || input.size() > static_cast<std::size_t>(LZ4_MAX_INPUT_SIZE)) {
        return 0;
    }
    const int written = LZ4_compress_fast_extState_fastReset(
        state_.get(), reinterpret_cast<const char*>(input.data()),
        reinterpret_cast<char*>(out.data()), static_cast<int>(input.size()),
        static_cast<int>(out.size()), 1);
    return written <= 0 ? 0 : static_cast<std::size_t>(written);
}

std::vector<std::byte> compress_block(std::span<const std::byte> input, CompressionLevel level) {
    // Empty to empty, keeping an empty span's null pointer out of LZ4.
    if (input.empty()) {
        return {};
    }

    const std::size_t bound = compress_bound(input.size());
    if (bound == 0) {
        return {};
    }

    std::vector<std::byte> out(bound);
    const int written =
        level == CompressionLevel::FAST
            ? LZ4_compress_default(reinterpret_cast<const char*>(input.data()),
                                   reinterpret_cast<char*>(out.data()),
                                   static_cast<int>(input.size()), static_cast<int>(bound))
            : LZ4_compress_HC(reinterpret_cast<const char*>(input.data()),
                              reinterpret_cast<char*>(out.data()), static_cast<int>(input.size()),
                              static_cast<int>(bound), LZ4HC_CLEVEL_DEFAULT);
    if (written <= 0) {
        return {};
    }

    out.resize(static_cast<std::size_t>(written));
    return out;
}

void compress_block_into(std::span<const std::byte> input,
                         CompressionLevel level,
                         std::vector<std::byte>& out) {
    if (input.empty()) {
        out.clear();
        return;
    }

    const std::size_t bound = compress_bound(input.size());
    if (bound == 0) {
        out.clear();
        return;
    }

    out.resize(bound);
    const int written =
        level == CompressionLevel::FAST
            ? LZ4_compress_default(reinterpret_cast<const char*>(input.data()),
                                   reinterpret_cast<char*>(out.data()),
                                   static_cast<int>(input.size()), static_cast<int>(bound))
            : LZ4_compress_HC(reinterpret_cast<const char*>(input.data()),
                              reinterpret_cast<char*>(out.data()), static_cast<int>(input.size()),
                              static_cast<int>(bound), LZ4HC_CLEVEL_DEFAULT);
    out.resize(written <= 0 ? 0 : static_cast<std::size_t>(written));
}

std::optional<std::vector<std::byte>> decompress_block(std::span<const std::byte> compressed,
                                                       std::size_t original_size) {
    constexpr auto kIntMax = static_cast<std::size_t>(std::numeric_limits<int>::max());
    if (compressed.size() > kIntMax || original_size > kIntMax) {
        return std::nullopt;
    }
    // A forged size beyond LZ4's expansion bound is refused before it is allocated.
    if (original_size > compressed.size() * kMaxExpansion + kExpansionSlack) {
        return std::nullopt;
    }

    if (original_size == 0) {
        if (!compressed.empty()) {
            return std::nullopt;
        }
        return std::vector<std::byte>{};
    }
    if (compressed.empty()) {
        return std::nullopt;
    }

    std::vector<std::byte> out(original_size);
    const int produced = LZ4_decompress_safe(
        reinterpret_cast<const char*>(compressed.data()), reinterpret_cast<char*>(out.data()),
        static_cast<int>(compressed.size()), static_cast<int>(original_size));

    if (produced < 0 || static_cast<std::size_t>(produced) != original_size) {
        return std::nullopt;
    }
    return out;
}

bool decompress_block_into(std::span<const std::byte> compressed,
                           std::span<std::byte> out) noexcept {
    constexpr auto kIntMax = static_cast<std::size_t>(std::numeric_limits<int>::max());
    if (compressed.empty() || out.empty() || compressed.size() > kIntMax || out.size() > kIntMax) {
        return false;
    }
    const int produced = LZ4_decompress_safe(
        reinterpret_cast<const char*>(compressed.data()), reinterpret_cast<char*>(out.data()),
        static_cast<int>(compressed.size()), static_cast<int>(out.size()));
    return produced >= 0 && static_cast<std::size_t>(produced) == out.size();
}

std::optional<std::vector<std::byte>> decompress_block_prefix(std::span<const std::byte> compressed,
                                                              std::size_t original_size) {
    constexpr auto kIntMax = static_cast<std::size_t>(std::numeric_limits<int>::max());
    if (compressed.size() > kIntMax || original_size > kIntMax) {
        return std::nullopt;
    }
    if (original_size > compressed.size() * kMaxExpansion + kExpansionSlack) {
        return std::nullopt;
    }
    if (original_size == 0) {
        return std::vector<std::byte>{};
    }
    if (compressed.empty()) {
        return std::nullopt;
    }

    std::vector<std::byte> out(original_size);
    const int produced = LZ4_decompress_safe_partial(
        reinterpret_cast<const char*>(compressed.data()), reinterpret_cast<char*>(out.data()),
        static_cast<int>(compressed.size()), static_cast<int>(original_size),
        static_cast<int>(original_size));
    if (produced < 0 || static_cast<std::size_t>(produced) != original_size) {
        return std::nullopt;
    }
    return out;
}

} // namespace oeme::core
