// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/disruptor/sequencer.hpp"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace oeme::core {

template <typename T>
class RingBuffer {
public:
    explicit RingBuffer(std::size_t capacity)
        : sequencer_{capacity}, slots_(sequencer_.capacity()) {}

    RingBuffer(const RingBuffer&) = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;

    [[nodiscard]] T& operator[](std::int64_t sequence) noexcept {
        return slots_[static_cast<std::size_t>(sequence) & mask()];
    }

    [[nodiscard]] const T& operator[](std::int64_t sequence) const noexcept {
        return slots_[static_cast<std::size_t>(sequence) & mask()];
    }

    [[nodiscard]] MultiProducerSequencer& sequencer() noexcept { return sequencer_; }
    [[nodiscard]] const MultiProducerSequencer& sequencer() const noexcept { return sequencer_; }

    [[nodiscard]] std::size_t capacity() const noexcept { return sequencer_.capacity(); }

    /// The slots and their index mask, for loops that keep both in registers.
    [[nodiscard]] T* slots() noexcept { return slots_.data(); }
    [[nodiscard]] std::size_t mask() const noexcept { return sequencer_.capacity() - 1; }

    template <typename Fill>
    std::int64_t publish_event(Fill&& fill) {
        const std::int64_t sequence = sequencer_.next();
        fill((*this)[sequence], sequence);
        sequencer_.publish(sequence);
        return sequence;
    }

private:
    MultiProducerSequencer sequencer_;
    std::vector<T> slots_;
};

} // namespace oeme::core
