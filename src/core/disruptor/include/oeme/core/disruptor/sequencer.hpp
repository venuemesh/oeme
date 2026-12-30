// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/disruptor/sequence.hpp"
#include "oeme/core/disruptor/wait_monitor.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace oeme::core {

/// Each slot records the lap it was last published on, as producers finish out of order.
class MultiProducerSequencer {
public:
    explicit MultiProducerSequencer(std::size_t capacity);

    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

    /// The highest sequence claimed, not the highest published.
    [[nodiscard]] std::int64_t cursor() const noexcept { return cursor_.get(); }

    /// Call before anything is published: the claim path reads the list unsynchronised.
    void add_gating_sequence(const Sequence& sequence);

    [[nodiscard]] std::int64_t minimum_gating_sequence() const noexcept;

    static constexpr std::int64_t kHalted = std::numeric_limits<std::int64_t>::min();

    /// A halted claim may have moved the cursor, which is harmless: a halted sequencer is dead.
    [[nodiscard]] std::int64_t next(std::int64_t n = 1);

    void halt() noexcept {
        halted_.store(true, std::memory_order_release);
        monitor_.signal_all();
    }

    [[nodiscard]] bool halted() const noexcept { return halted_.load(std::memory_order_acquire); }

    [[nodiscard]] bool try_next(std::int64_t n, std::int64_t& out) noexcept;

    /// Release: the slot's contents happen before any consumer sees it available.
    void publish(std::int64_t sequence) noexcept;

    /// Marks in ascending order, so a forward scan never sees a hole before a filled slot.
    void publish(std::int64_t lo, std::int64_t hi) noexcept;

    [[nodiscard]] bool is_available(std::int64_t sequence) const noexcept;

    [[nodiscard]] std::int64_t highest_published(std::int64_t lower,
                                                 std::int64_t available) const noexcept;

    [[nodiscard]] std::int64_t remaining_capacity() const noexcept;

    [[nodiscard]] WaitMonitor& monitor() noexcept { return monitor_; }

    /// Anything besides publication that could unblock a stage must signal too.
    void signal_all_when_blocking() noexcept { monitor_.signal_all(); }

    [[nodiscard]] bool validate_internal_state() const noexcept;

private:
    [[nodiscard]] std::size_t slot_of(std::int64_t sequence) const noexcept {
        return static_cast<std::size_t>(sequence) & mask_;
    }

    /// Laps are cut to 32 bits and wrap; only equality and the lap before, unsigned, are compared.
    [[nodiscard]] std::int32_t lap_of(std::int64_t sequence) const noexcept {
        return static_cast<std::int32_t>(sequence >> index_shift_);
    }

    void set_available(std::int64_t sequence) noexcept;

    std::size_t capacity_;
    std::size_t mask_;
    std::int32_t index_shift_;

    Sequence cursor_;

    /// The last known slowest consumer, so a claim with room skips the gating list.
    Sequence gating_cache_;

    std::vector<const Sequence*> gating_sequences_;
    std::vector<std::atomic<std::int32_t>> available_;

    std::atomic<bool> halted_{false};

    WaitMonitor monitor_;
};

} // namespace oeme::core
