// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/disruptor/sequencer.hpp"

#include <algorithm>
#include <bit>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace oeme::core {
namespace {

constexpr int kProducerSpinLimit = 200;
constexpr int kProducerYieldLimit = 100;
constexpr long kProducerYieldsPerSleep = 1'000;

std::size_t checked_capacity(std::size_t capacity) {
    if (capacity < 2 || !std::has_single_bit(capacity)) {
        throw std::invalid_argument{"ring buffer capacity must be a power of two, at least 2"};
    }
    return capacity;
}

} // namespace

MultiProducerSequencer::MultiProducerSequencer(std::size_t capacity)
    : capacity_{checked_capacity(capacity)},
      mask_{capacity_ - 1},
      index_shift_{std::countr_zero(capacity_)},
      available_(capacity_) {
    // Not zero: lap zero is a real lap.
    for (std::atomic<std::int32_t>& entry : available_) {
        entry.store(-1, std::memory_order_relaxed);
    }
}

void MultiProducerSequencer::add_gating_sequence(const Sequence& sequence) {
    gating_sequences_.push_back(&sequence);
}

std::int64_t MultiProducerSequencer::minimum_gating_sequence() const noexcept {
    if (gating_sequences_.empty()) {
        return cursor_.get();
    }
    std::int64_t minimum = gating_sequences_.front()->get();
    for (const Sequence* sequence : gating_sequences_) {
        minimum = std::min(minimum, sequence->get());
    }
    return minimum;
}

std::int64_t MultiProducerSequencer::next(std::int64_t n) {
    if (halted()) {
        return kHalted;
    }
    const std::int64_t claimed = cursor_.add_and_get(n);

    const std::int64_t wrap_point = claimed - static_cast<std::int64_t>(capacity_);

    // Acquire/release on the cache carries the consumer's happens-before edge to producers
    // that skip reading it, so their slot write cannot race the consumer's last read.
    if (wrap_point > gating_cache_.get()) {
        int spin = kProducerSpinLimit;
        long yields = 0;
        std::int64_t minimum = minimum_gating_sequence();
        while (wrap_point > minimum) {
            if (halted()) {
                return kHalted;
            }
            if (spin > kProducerYieldLimit) {
                --spin;
            } else if (spin > 0) {
                std::this_thread::yield();
                --spin;
            } else {
                // Mostly yield, so back-pressure never pays a scheduler tick; the
                // occasional sleep bounds what a stalled pipeline burns.
                if (++yields % kProducerYieldsPerSleep == 0) {
                    std::this_thread::sleep_for(std::chrono::microseconds{50});
                } else {
                    std::this_thread::yield();
                }
            }
            minimum = minimum_gating_sequence();
        }
        gating_cache_.set(minimum);
    }

    return claimed;
}

bool MultiProducerSequencer::try_next(std::int64_t n, std::int64_t& out) noexcept {
    std::int64_t current = cursor_.get();
    while (true) {
        const std::int64_t claimed = current + n;
        if (claimed - static_cast<std::int64_t>(capacity_) > minimum_gating_sequence()) {
            return false;
        }
        if (cursor_.compare_and_set(current, claimed)) {
            out = claimed;
            return true;
        }
        current = cursor_.get();
    }
}

void MultiProducerSequencer::set_available(std::int64_t sequence) noexcept {
    available_[slot_of(sequence)].store(lap_of(sequence), std::memory_order_release);
}

void MultiProducerSequencer::publish(std::int64_t sequence) noexcept {
    set_available(sequence);
    monitor_.signal_all();
}

void MultiProducerSequencer::publish(std::int64_t lo, std::int64_t hi) noexcept {
    for (std::int64_t sequence = lo; sequence <= hi; ++sequence) {
        set_available(sequence);
    }
    monitor_.signal_all();
}

bool MultiProducerSequencer::is_available(std::int64_t sequence) const noexcept {
    return available_[slot_of(sequence)].load(std::memory_order_acquire) == lap_of(sequence);
}

std::int64_t MultiProducerSequencer::highest_published(std::int64_t lower,
                                                       std::int64_t available) const noexcept {
    for (std::int64_t sequence = lower; sequence <= available; ++sequence) {
        if (!is_available(sequence)) {
            return sequence - 1;
        }
    }
    return available;
}

std::int64_t MultiProducerSequencer::remaining_capacity() const noexcept {
    const std::int64_t consumed = minimum_gating_sequence();
    const std::int64_t produced = cursor_.get();
    return static_cast<std::int64_t>(capacity_) - (produced - consumed);
}

bool MultiProducerSequencer::validate_internal_state() const noexcept {
    const std::int64_t produced = cursor_.get();
    const std::int64_t slowest = minimum_gating_sequence();

    if (slowest > produced) {
        return false;
    }
    if (produced - slowest > static_cast<std::int64_t>(capacity_)) {
        return false;
    }

    // Each slot within a lap of the cursor holds this lap or the one before, modulo 2^32.
    for (std::int64_t sequence =
             std::max<std::int64_t>(produced - static_cast<std::int64_t>(capacity_) + 1, 0);
         sequence <= produced; ++sequence) {
        const auto marked = static_cast<std::uint32_t>(
            available_[slot_of(sequence)].load(std::memory_order_acquire));
        const auto lap = static_cast<std::uint32_t>(lap_of(sequence));
        if (marked != lap && marked != lap - 1U) {
            return false;
        }
    }

    return true;
}

} // namespace oeme::core
