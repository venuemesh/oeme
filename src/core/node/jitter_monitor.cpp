// SPDX-License-Identifier: Apache-2.0
#include "oeme/core/node/jitter_monitor.hpp"

#include "oeme/core/common/platform.hpp"
#include "oeme/core/common/tick_rate.hpp"

#include <algorithm>
#include <cmath>
#include <system_error>

#include <pthread.h>
#include <sched.h>

namespace oeme::core {

namespace {

void raise_to(std::atomic<std::int64_t>& to, std::int64_t value) noexcept {
    std::int64_t now = to.load(std::memory_order_relaxed);
    while (value > now && !to.compare_exchange_weak(now, value, std::memory_order_relaxed)) {
    }
}

} // namespace

bool JitterMonitor::start() {
    if (running()) {
        return true;
    }
    stop_.store(false, std::memory_order_relaxed);
    thread_ = std::thread{[this] { run(); }};
    if (config_.cpu < 0) {
        return true;
    }
    if (config_.cpu >= CPU_SETSIZE) {
        failure_ = "could not pin the jitter thread to CPU " + std::to_string(config_.cpu)
                   + ": past the CPU set";
        stop();
        return false;
    }
    cpu_set_t wanted;
    CPU_ZERO(&wanted);
    CPU_SET(static_cast<std::size_t>(config_.cpu), &wanted);
    if (const int set = ::pthread_setaffinity_np(thread_.native_handle(), sizeof(wanted), &wanted);
        set != 0) {
        failure_ = "could not pin the jitter thread to CPU " + std::to_string(config_.cpu) + ": "
                   + std::error_code{set, std::generic_category()}.message();
        stop();
        return false;
    }
    return true;
}

void JitterMonitor::stop() noexcept {
    if (thread_.joinable()) {
        stop_.store(true, std::memory_order_relaxed);
        thread_.join();
    }
}

JitterMonitor::Window JitterMonitor::take_window() noexcept {
    const std::uint64_t count = pauses_.count();
    const Window window{.pauses = count - window_count_,
                        .max_ns = window_max_.exchange(0, std::memory_order_relaxed)};
    window_count_ = count;
    return window;
}

namespace {

std::uint64_t tsc() noexcept {
    return platform::ticks();
}

} // namespace

void JitterMonitor::run() noexcept {
    std::uint64_t (*const read)() = config_.clock != nullptr ? config_.clock : &tsc;
    const TickRate rate;
    const auto per_tick = [&] {
        return config_.clock_ticks_per_second > 0.0 ? 1e9 / config_.clock_ticks_per_second
                                                    : 1e9 / rate.ticks_per_second();
    };
    if (config_.clock_ticks_per_second <= 0.0) {
        const auto calibrate_until =
            std::chrono::steady_clock::now() + std::chrono::milliseconds{5};
        while (std::chrono::steady_clock::now() < calibrate_until
               && !stop_.load(std::memory_order_relaxed)) {
        }
    }
    double nanos_per_tick = per_tick();
    const auto in_ticks = [&](std::int64_t nanos) {
        return static_cast<std::uint64_t>(
            std::llround(static_cast<double>(nanos) / nanos_per_tick));
    };
    std::uint64_t threshold = in_ticks(config_.threshold.count());
    std::uint64_t interval = in_ticks(std::chrono::nanoseconds{config_.interval}.count());

    std::uint64_t last = read();
    std::uint64_t interval_end = last + interval;
    std::uint64_t interval_largest = 0;
    while (!stop_.load(std::memory_order_relaxed)) {
        const std::uint64_t now = read();
        const std::uint64_t gap = now - last;
        last = now;
        interval_largest = std::max(interval_largest, gap);
        if (gap >= threshold) [[unlikely]] {
            const auto nanos = static_cast<std::int64_t>(static_cast<double>(gap) * nanos_per_tick);
            pauses_.record(nanos);
            raise_to(window_max_, nanos);
        }
        if (now >= interval_end) [[unlikely]] {
            const auto largest =
                static_cast<std::int64_t>(static_cast<double>(interval_largest) * nanos_per_tick);
            interval_max_.store(largest, std::memory_order_relaxed);
            raise_to(max_, largest);
            nanos_per_tick = per_tick();
            threshold = in_ticks(config_.threshold.count());
            interval = in_ticks(std::chrono::nanoseconds{config_.interval}.count());
            interval_largest = 0;
            interval_end = now + interval;
            last = read(); // so the bookkeeping above does not count as a pause
        }
    }
}

} // namespace oeme::core
