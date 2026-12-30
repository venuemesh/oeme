// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace oeme::core {

enum class CompressionLevel {
    FAST,
    HIGH,
};

[[nodiscard]] std::vector<std::byte> compress_block(
    std::span<const std::byte> input,
    CompressionLevel level = CompressionLevel::FAST);

[[nodiscard]] std::optional<std::vector<std::byte>> decompress_block(
    std::span<const std::byte> compressed,
    std::size_t original_size);

[[nodiscard]] bool decompress_block_into(std::span<const std::byte> compressed,
                                         std::span<std::byte> out) noexcept;

void compress_block_into(std::span<const std::byte> input,
                         CompressionLevel level,
                         std::vector<std::byte>& out);

[[nodiscard]] std::optional<std::vector<std::byte>> decompress_block_prefix(
    std::span<const std::byte> compressed,
    std::size_t original_size);

class FastCompressor {
public:
    FastCompressor();

    [[nodiscard]] std::size_t compress(std::span<const std::byte> input,
                                       std::span<std::byte> out) noexcept;

private:
    std::unique_ptr<std::byte[]> state_;
};

[[nodiscard]] std::size_t compress_bound(std::size_t input_size) noexcept;

} // namespace oeme::core
