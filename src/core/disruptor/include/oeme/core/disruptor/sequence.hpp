// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>

namespace oeme::core {

/// 128, not 64: the adjacent-line prefetcher moves lines in pairs.
inline constexpr std::size_t kCounterIsolation = 128;

class alignas(kCounterIsolation) Sequence {
public:
    static constexpr std::int64_t kInitial = -1;

    explicit Sequence(std::int64_t initial = kInitial) noexcept : value_{initial} {}

    Sequence(const Sequence&) = delete;
    Sequence& operator=(const Sequence&) = delete;

    /// Acquire: pairs with `set`, making the slots written before it visible.
    [[nodiscard]] std::int64_t get() const noexcept {
        return value_.load(std::memory_order_acquire);
    }

    /// Release: pairs with `get`.
    void set(std::int64_t value) noexcept { value_.store(value, std::memory_order_release); }

    // No relaxed accessor: every counter is read by another thread, and a relaxed
    // read would drop the happens-before edge that makes overwriting a slot safe.

    std::int64_t add_and_get(std::int64_t delta) noexcept {
        return value_.fetch_add(delta, std::memory_order_acq_rel) + delta;
    }

    std::int64_t increment_and_get() noexcept { return add_and_get(1); }

    bool compare_and_set(std::int64_t expected, std::int64_t desired) noexcept {
        return value_.compare_exchange_strong(expected, desired, std::memory_order_acq_rel,
                                              std::memory_order_relaxed);
    }

private:
    std::atomic<std::int64_t> value_;

    // Tail pad: two of these in an array never share a 128-byte pair.
    [[maybe_unused]] char padding_[kCounterIsolation - sizeof(std::atomic<std::int64_t>)]{};
};

static_assert(sizeof(Sequence) == kCounterIsolation);
static_assert(alignof(Sequence) == kCounterIsolation);

} // namespace oeme::core
