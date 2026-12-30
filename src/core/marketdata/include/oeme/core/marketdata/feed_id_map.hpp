// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace oeme::core {

/// Clients choose the ids, so the hash multiplier is drawn per process: no offline collisions.
class FeedIdMap {
public:
    static constexpr std::uint32_t kNil = UINT32_MAX;

    FeedIdMap() noexcept : multiplier_{drawn_multiplier()} {}
    explicit FeedIdMap(std::uint64_t multiplier) noexcept : multiplier_{multiplier | 1U} {}

    [[nodiscard]] std::uint32_t find(std::int64_t key) const noexcept;
    void insert(std::int64_t key, std::uint32_t value);
    void erase(std::int64_t key) noexcept;
    [[nodiscard]] std::size_t size() const noexcept { return size_; }

    /// The product's top bits, which every bit of the id reaches; `slots` is a power of two.
    [[nodiscard]] std::size_t home_in(std::int64_t key, std::size_t slots) const noexcept {
        const std::uint64_t product = static_cast<std::uint64_t>(key) * multiplier_;
        const int bits = std::countr_zero(slots);
        return bits == 0 ? 0 : product >> (64 - bits);
    }

    [[nodiscard]] static std::uint64_t drawn_multiplier();

private:
    // Not a sentinel key: every 64-bit value is a possible id.
    struct Slot {
        std::int64_t key = 0;
        std::uint32_t value = 0;
        bool used = false;
    };
    [[nodiscard]] std::size_t home(std::int64_t key) const noexcept {
        return home_in(key, mask_ + 1);
    }
    void grow();
    std::vector<Slot> slots_;
    std::size_t mask_ = 0;
    std::size_t size_ = 0;
    std::uint64_t multiplier_;
};

} // namespace oeme::core
