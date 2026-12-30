// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/disruptor/sequence_barrier.hpp"

#include <algorithm>
#include <thread>
#include <utility>

namespace oeme::core {

SequenceBarrier::SequenceBarrier(MultiProducerSequencer& sequencer,
                                 std::vector<const Sequence*> dependents,
                                 WaitSpec spec)
    : sequencer_{&sequencer},
      dependents_{std::move(dependents)},
      spec_{spec},
      budget_{spec.spin_limit} {}

void SequenceBarrier::add_dependent(const Sequence& sequence) {
    dependents_.push_back(&sequence);
}

std::int64_t SequenceBarrier::cursor() const noexcept {
    if (dependents_.empty()) {
        return sequencer_->cursor();
    }
    std::int64_t minimum = dependents_.front()->get();
    for (const Sequence* dependent : dependents_) {
        minimum = std::min(minimum, dependent->get());
    }
    return minimum;
}

void SequenceBarrier::alert() noexcept {
    alerted_.store(true, std::memory_order_release);
    // A stage parked on the condition variable is not looking at the flag.
    sequencer_->signal_all_when_blocking();
}

void SequenceBarrier::clear_alert() noexcept {
    alerted_.store(false, std::memory_order_release);
}

std::int64_t SequenceBarrier::wait_for(std::int64_t sequence) noexcept {
    if (alerted()) {
        return kAlerted;
    }

    const int yield_limit = spec_.yield_limit();
    const bool blocks = spec_.blocks();

    std::int64_t available = cursor();
    // Spin the adaptive budget before parking, unless the last park ran out empty.
    const bool short_at_first = available < sequence;
    bool parked = false;
    std::int64_t spin = blocks ? (idle_ ? 1 : budget_) : spec_.spin_limit;
    last_spin_ = spin;

    while (available < sequence && spin > 0) {
        if (spin < yield_limit && spin > 1) {
            std::this_thread::yield();
        } else if (blocks && spin == 1) {
            const std::int64_t observed = available;
            // Tested under the monitor's lock, so a publication before the wait is not lost.
            sequencer_->monitor().wait_once([&] { return !alerted() && cursor() == observed; },
                                            spec_.park_timeout);
            if (alerted()) {
                return kAlerted;
            }
            // One park per call, then answer, so an idle stage reaches its timers.
            available = cursor();
            idle_ = true;
            parked = true;
            break;
        }
        --spin;
        available = cursor();
    }

    if (available < sequence) {
        if (parked) {
            budget_ = spec_.spin_limit;
        }
        return available;
    }

    if (blocks && short_at_first && !parked) {
        budget_ = adapted(budget_, spec_.spin_limit);
    }
    idle_ = false;
    if (!dependents_.empty()) {
        // Upstream stages only ever pass what was published, so no scan is needed.
        return available;
    }
    // Producers finish out of order: the cursor is claimed, not published.
    return sequencer_->highest_published(sequence, available);
}

} // namespace oeme::core
