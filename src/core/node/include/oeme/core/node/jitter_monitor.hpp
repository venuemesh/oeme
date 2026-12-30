// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/core/common/live_histogram.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>

namespace oeme::core {

class JitterMonitor {
public:
    struct Config {
        int cpu = -1;
        std::chrono::nanoseconds threshold{10'000};
        std::chrono::milliseconds interval{10'000};
        std::uint64_t (*clock)() = nullptr;
        double clock_ticks_per_second = 0.0;
    };

    explicit JitterMonitor(Config config) noexcept : config_{config} {}
    ~JitterMonitor() { stop(); }
    JitterMonitor(const JitterMonitor&) = delete;
    JitterMonitor& operator=(const JitterMonitor&) = delete;

    bool start();
    void stop() noexcept;
    [[nodiscard]] bool running() const noexcept { return thread_.joinable(); }
    [[nodiscard]] const std::string& failure() const noexcept { return failure_; }
    [[nodiscard]] const Config& config() const noexcept { return config_; }

    [[nodiscard]] const LiveHistogram& pauses() const noexcept { return pauses_; }
    /// Includes sub-threshold gaps.
    [[nodiscard]] std::int64_t interval_max_ns() const noexcept {
        return interval_max_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::int64_t max_ns() const noexcept {
        return max_.load(std::memory_order_relaxed);
    }

    /// One caller only.
    struct Window {
        std::uint64_t pauses = 0;
        std::int64_t max_ns = 0;
    };
    Window take_window() noexcept;

private:
    void run() noexcept;

    Config config_;
    std::thread thread_;
    std::atomic<bool> stop_{false};
    std::string failure_;
    LiveHistogram pauses_;
    std::atomic<std::int64_t> interval_max_{0};
    std::atomic<std::int64_t> max_{0};
    std::atomic<std::int64_t> window_max_{0};
    std::uint64_t window_count_ = 0;
};

} // namespace oeme::core
