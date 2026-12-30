// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <chrono>

namespace oeme::core {

class ReplicationClock {
public:
    using time_point = std::chrono::steady_clock::time_point;

    virtual ~ReplicationClock() = default;
    [[nodiscard]] virtual time_point now() const noexcept = 0;

    [[nodiscard]] static const ReplicationClock& steady() noexcept;
};

class SteadyClock final : public ReplicationClock {
public:
    [[nodiscard]] time_point now() const noexcept override {
        return std::chrono::steady_clock::now();
    }
};

inline const ReplicationClock& ReplicationClock::steady() noexcept {
    static const SteadyClock clock;
    return clock;
}

class ManualClock final : public ReplicationClock {
public:
    ManualClock() : at_{std::chrono::steady_clock::now().time_since_epoch().count()} {}

    [[nodiscard]] time_point now() const noexcept override {
        return time_point{std::chrono::steady_clock::duration{at_.load(std::memory_order_acquire)}};
    }

    void advance(std::chrono::steady_clock::duration by) noexcept {
        at_.fetch_add(by.count(), std::memory_order_acq_rel);
    }

private:
    std::atomic<std::chrono::steady_clock::rep> at_;
};

} // namespace oeme::core
