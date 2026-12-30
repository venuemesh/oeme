// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>

#include "oeme/core/common/platform.hpp"

namespace oeme::core {

[[nodiscard]] inline std::uint64_t trace_ticks() noexcept {
    return platform::ticks();
}

/// One writer; readers see up to the counts published with release.
class StageTrace {
public:
    struct Mark {
        std::uint64_t ticks = 0;
        std::int64_t sequence = 0;
    };

    StageTrace(std::string name, std::int64_t lo, std::int64_t hi)
        : name_{std::move(name)},
          lo_{lo},
          hi_{hi},
          // A batch at least a command, and a release or two a batch.
          pickup_room_{static_cast<std::size_t>(hi > lo ? hi - lo : 0) + 16},
          release_room_{2 * pickup_room_},
          pickups_{std::make_unique<Mark[]>(pickup_room_)},
          releases_{std::make_unique<Mark[]>(release_room_)} {}

    void pickup(std::int64_t from, std::int64_t to) noexcept {
        const std::size_t n = pickup_count_.load(std::memory_order_relaxed);
        if (done_.load(std::memory_order_relaxed) || to < lo_ || from >= hi_ || n == pickup_room_) {
            return;
        }
        pickups_[n] = Mark{.ticks = trace_ticks(), .sequence = to};
        pickup_count_.store(n + 1, std::memory_order_release);
    }

    void release(std::int64_t up_to) noexcept {
        const std::size_t n = release_count_.load(std::memory_order_relaxed);
        if (done_.load(std::memory_order_relaxed) || up_to < lo_ || n == release_room_) {
            return;
        }
        releases_[n] = Mark{.ticks = trace_ticks(), .sequence = up_to};
        release_count_.store(n + 1, std::memory_order_release);
        if (up_to >= hi_ - 1) {
            done_.store(true, std::memory_order_release);
        }
    }

    [[nodiscard]] const std::string& name() const noexcept { return name_; }
    [[nodiscard]] std::int64_t lo() const noexcept { return lo_; }
    [[nodiscard]] std::int64_t hi() const noexcept { return hi_; }
    [[nodiscard]] std::span<const Mark> pickups() const noexcept {
        return {pickups_.get(), pickup_count_.load(std::memory_order_acquire)};
    }
    [[nodiscard]] std::span<const Mark> releases() const noexcept {
        return {releases_.get(), release_count_.load(std::memory_order_acquire)};
    }
    [[nodiscard]] bool complete() const noexcept { return done_.load(std::memory_order_acquire); }

private:
    std::string name_;
    std::int64_t lo_;
    std::int64_t hi_;
    std::size_t pickup_room_;
    std::size_t release_room_;
    std::unique_ptr<Mark[]> pickups_;
    std::unique_ptr<Mark[]> releases_;
    std::atomic<std::size_t> pickup_count_{0};
    std::atomic<std::size_t> release_count_{0};
    std::atomic<bool> done_{false};
};

} // namespace oeme::core
