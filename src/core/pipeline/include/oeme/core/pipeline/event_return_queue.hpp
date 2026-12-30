// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/matcher_event.hpp"
#include "oeme/core/disruptor/sequence.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <span>
#include <stdexcept>
#include <vector>

namespace oeme::core {

/// Hands consumed event chains back to their shard, the only writer of its pool's free list.
class EventReturnQueue {
public:
    /// Must exceed the chains outstanding, which the ring bounds.
    explicit EventReturnQueue(std::size_t capacity) : mask_{capacity - 1}, slots_(capacity) {
        if (capacity < 2 || !std::has_single_bit(capacity)) {
            throw std::invalid_argument{"event return queue capacity must be a power of two"};
        }
    }

    /// False when full, which a correctly sized queue never is: a defect, not back-pressure.
    [[nodiscard]] bool push(EventRef head) noexcept {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail - cached_head_ > mask_) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail - cached_head_ > mask_) {
                return false;
            }
        }
        slots_[tail & mask_] = head;
        // Release: the slot is written before the index that publishes it.
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] bool pop(EventRef& head) noexcept {
        return pop_some(std::span<EventRef>{&head, 1}) == 1;
    }

    [[nodiscard]] std::size_t pop_some(std::span<EventRef> into) noexcept {
        const std::size_t head_index = head_.load(std::memory_order_relaxed);
        if (head_index == cached_tail_) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (head_index == cached_tail_) {
                return 0;
            }
        }
        const std::size_t count = std::min(cached_tail_ - head_index, into.size());
        for (std::size_t i = 0; i < count; ++i) {
            into[i] = slots_[(head_index + i) & mask_];
        }
        head_.store(head_index + count, std::memory_order_release);
        return count;
    }

    [[nodiscard]] std::size_t size() const noexcept {
        return tail_.load(std::memory_order_acquire) - head_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::size_t capacity() const noexcept { return mask_ + 1; }

private:
    std::size_t mask_;
    std::vector<EventRef> slots_;

    // Each index sits on its own line, beside its owner's cached copy of the other's.
    alignas(kCounterIsolation) std::atomic<std::size_t> head_{0};
    std::size_t cached_tail_ = 0; ///< the consumer's
    alignas(kCounterIsolation) std::atomic<std::size_t> tail_{0};
    std::size_t cached_head_ = 0; ///< the producer's
};

} // namespace oeme::core
