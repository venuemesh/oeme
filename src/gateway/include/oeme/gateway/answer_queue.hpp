// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/gateway/router.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <vector>

namespace oeme::gateway {

/// A full ring spills, in order, to a locked list rather than wait, so a gateway blocked on a
/// full core cannot stall the results stage that would free it.
class AnswerQueue {
public:
    explicit AnswerQueue(std::size_t capacity);
    ~AnswerQueue();
    AnswerQueue(const AnswerQueue&) = delete;
    AnswerQueue& operator=(const AnswerQueue&) = delete;

    /// The producer's only call.
    void push(const Answer& answer);

    std::size_t take(std::vector<Answer>& out, std::size_t most);

    [[nodiscard]] bool empty() const noexcept;

    /// Call before sleeping on `wake_fd()`; false if there is something to take.
    [[nodiscard]] bool sleep() noexcept;
    void awake() noexcept;
    [[nodiscard]] int wake_fd() const noexcept { return wake_fd_; }
    void drain_wake() noexcept;

    [[nodiscard]] std::uint64_t spilled() const noexcept {
        return spilled_.load(std::memory_order_relaxed);
    }

    /// Any thread; approximate between push and take.
    [[nodiscard]] std::size_t aside() const noexcept {
        return aside_.load(std::memory_order_relaxed);
    }

private:
    static constexpr std::size_t kLine = 64;

    std::unique_ptr<Answer[]> slots_;
    std::size_t mask_;
    alignas(kLine) std::atomic<std::uint64_t> head_{0};
    alignas(kLine) std::atomic<std::uint64_t> tail_{0};
    std::uint64_t cached_head_ = 0; ///< the producer's view of head_
    alignas(kLine) std::atomic<bool> spilling_{false};
    std::atomic<bool> sleeping_{false};
    std::atomic<std::uint64_t> spilled_{0};
    std::atomic<std::size_t> aside_{0};
    std::mutex spill_lock_;
    std::vector<Answer> spill_;
    /// Consumer-only, older than spill_; `spilling_` stays set until both are empty, keeping order.
    std::vector<Answer> backlog_;
    std::size_t backlog_at_ = 0;
    int wake_fd_ = -1;
};

} // namespace oeme::gateway
