// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace oeme::core {

/// Big-endian. One resize per write, not per byte: a stage waits while its snapshot is written.
class BytesWriter {
public:
    BytesWriter() = default;
    /// Keeps `buffer`'s memory, so reusing the last snapshot's avoids allocation and page faults.
    explicit BytesWriter(std::vector<std::byte> buffer) noexcept : bytes_(std::move(buffer)) {
        bytes_.clear();
    }

    void write_i8(std::int8_t value) { bytes_.push_back(static_cast<std::byte>(value)); }

    void write_i32(std::int32_t value) { put_i32(grow(4), value); }

    void write_i64(std::int64_t value) {
        const auto bits = static_cast<std::uint64_t>(value);
        std::byte* const at = grow(8);
        for (std::size_t i = 0; i < 8; ++i) {
            at[i] = static_cast<std::byte>((bits >> (56 - 8 * i)) & 0xFFU);
        }
    }

    void write_bytes(std::span<const std::byte> data) {
        bytes_.insert(bytes_.end(), data.begin(), data.end());
    }

    void pad_to(std::size_t alignment) {
        while (alignment != 0 && bytes_.size() % alignment != 0) {
            bytes_.push_back(std::byte{0});
        }
    }

    void patch_i32(std::size_t at, std::int32_t value) noexcept {
        put_i32(bytes_.data() + at, value);
    }

    [[nodiscard]] const std::vector<std::byte>& bytes() const noexcept { return bytes_; }
    [[nodiscard]] std::vector<std::byte> take() noexcept { return std::move(bytes_); }
    [[nodiscard]] std::size_t size() const noexcept { return bytes_.size(); }

    void reserve(std::size_t capacity) { bytes_.reserve(capacity); }

    void clear() noexcept { bytes_.clear(); }

private:
    [[nodiscard]] std::byte* grow(std::size_t count) {
        const std::size_t at = bytes_.size();
        bytes_.resize(at + count);
        return bytes_.data() + at;
    }

    static void put_i32(std::byte* at, std::int32_t value) noexcept {
        const auto bits = static_cast<std::uint32_t>(value);
        for (std::size_t i = 0; i < 4; ++i) {
            at[i] = static_cast<std::byte>((bits >> (24 - 8 * i)) & 0xFFU);
        }
    }

    std::vector<std::byte> bytes_;
};

class BytesReader {
public:
    explicit BytesReader(std::span<const std::byte> data) noexcept : data_{data} {}

    [[nodiscard]] std::optional<std::int8_t> read_i8() noexcept {
        if (remaining() < 1) {
            return std::nullopt;
        }
        return static_cast<std::int8_t>(data_[position_++]);
    }

    [[nodiscard]] std::optional<std::int32_t> read_i32() noexcept {
        if (remaining() < 4) {
            return std::nullopt;
        }
        std::uint32_t bits = 0;
        for (int i = 0; i < 4; ++i) {
            bits = (bits << 8) | static_cast<std::uint32_t>(data_[position_++]);
        }
        return static_cast<std::int32_t>(bits);
    }

    [[nodiscard]] std::optional<std::int64_t> read_i64() noexcept {
        if (remaining() < 8) {
            return std::nullopt;
        }
        std::uint64_t bits = 0;
        for (int i = 0; i < 8; ++i) {
            bits = (bits << 8) | static_cast<std::uint64_t>(data_[position_++]);
        }
        return static_cast<std::int64_t>(bits);
    }

    [[nodiscard]] std::optional<std::int8_t> peek_i8() const noexcept {
        if (remaining() < 1) {
            return std::nullopt;
        }
        return static_cast<std::int8_t>(data_[position_]);
    }

    [[nodiscard]] std::span<const std::byte> rest() const noexcept {
        return data_.subspan(position_);
    }

    [[nodiscard]] bool skip(std::size_t count) noexcept {
        if (remaining() < count) {
            return false;
        }
        position_ += count;
        return true;
    }

    [[nodiscard]] std::size_t remaining() const noexcept { return data_.size() - position_; }
    [[nodiscard]] bool exhausted() const noexcept { return remaining() == 0; }

private:
    std::span<const std::byte> data_;
    std::size_t position_ = 0;
};

/// A hash map's entries in key order, so a snapshot's bytes depend only on the state.
template <typename Map>
[[nodiscard]] std::vector<const typename Map::value_type*> in_key_order(const Map& map) {
    std::vector<const typename Map::value_type*> entries;
    entries.reserve(map.size());
    for (const auto& entry : map) {
        entries.push_back(&entry);
    }
    std::sort(entries.begin(), entries.end(),
              [](const auto* a, const auto* b) { return a->first < b->first; });
    return entries;
}

} // namespace oeme::core
