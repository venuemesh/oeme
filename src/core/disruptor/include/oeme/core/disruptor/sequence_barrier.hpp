// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/disruptor/sequence.hpp"
#include "oeme/core/disruptor/sequencer.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <vector>

namespace oeme::core {

struct WaitSpec {
    CoreWaitStrategy strategy = CoreWaitStrategy::BLOCKING;
    int spin_limit = 1'000;

    /// The deadline lets an idle stage run its timers.
    std::chrono::nanoseconds park_timeout{std::chrono::microseconds{50}};

    [[nodiscard]] constexpr int yield_limit() const noexcept {
        return strategy == CoreWaitStrategy::YIELDING ? spin_limit / 2 : 0;
    }

    [[nodiscard]] constexpr bool blocks() const noexcept {
        return strategy == CoreWaitStrategy::BLOCKING;
    }

    [[nodiscard]] static constexpr WaitSpec grouping(CoreWaitStrategy strategy) noexcept {
        return WaitSpec{.strategy = strategy, .spin_limit = 1'000};
    }

    /// The R1 master spins longer: it is on the latency path and its work comes in bursts.
    [[nodiscard]] static constexpr WaitSpec risk_master(CoreWaitStrategy strategy) noexcept {
        return WaitSpec{.strategy = strategy, .spin_limit = 5'000};
    }

    /// The R2 slave never waits in the barrier: a matching shard may still be inside
    /// a group the master has finished, so the slave's own loop yields instead.
    [[nodiscard]] static constexpr WaitSpec slave() noexcept {
        return WaitSpec{.strategy = CoreWaitStrategy::SECOND_STEP_NO_WAIT, .spin_limit = 0};
    }
};

class SequenceBarrier {
public:
    static constexpr std::int64_t kAlerted = std::numeric_limits<std::int64_t>::min();

    SequenceBarrier(MultiProducerSequencer& sequencer,
                    std::vector<const Sequence*> dependents,
                    WaitSpec spec);

    /// Wiring only, before anything runs: the wait path reads the list unsynchronised.
    void add_dependent(const Sequence& sequence);

    [[nodiscard]] std::int64_t wait_for(std::int64_t sequence) noexcept;

    [[nodiscard]] std::int64_t cursor() const noexcept;

    void alert() noexcept;
    void clear_alert() noexcept;
    [[nodiscard]] bool alerted() const noexcept { return alerted_.load(std::memory_order_acquire); }

    [[nodiscard]] const WaitSpec& spec() const noexcept { return spec_; }

    [[nodiscard]] bool idle() const noexcept { return idle_; }

    static constexpr std::int64_t kAdaptiveCeiling = 16;

    [[nodiscard]] std::int64_t spin_budget() const noexcept { return budget_; }

    [[nodiscard]] std::int64_t last_spin() const noexcept { return last_spin_; }

    [[nodiscard]] static constexpr std::int64_t adapted(std::int64_t budget,
                                                        std::int64_t base) noexcept {
        return std::min(2 * budget, kAdaptiveCeiling * base);
    }

private:
    MultiProducerSequencer* sequencer_;
    std::vector<const Sequence*> dependents_;
    WaitSpec spec_;
    std::atomic<bool> alerted_{false};
    // Read and written only by the stage that waits on this barrier.
    bool idle_ = true;
    std::int64_t budget_;
    std::int64_t last_spin_ = 0;
};

} // namespace oeme::core
