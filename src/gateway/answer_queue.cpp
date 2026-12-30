// SPDX-License-Identifier: Apache-2.0
#include "oeme/gateway/answer_queue.hpp"

#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <bit>
#include <cstddef>

namespace oeme::gateway {

AnswerQueue::AnswerQueue(std::size_t capacity)
    : slots_{std::make_unique<Answer[]>(std::bit_ceil(capacity < 2 ? std::size_t{2} : capacity))},
      mask_{std::bit_ceil(capacity < 2 ? std::size_t{2} : capacity) - 1},
      wake_fd_{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)} {}

AnswerQueue::~AnswerQueue() {
    if (wake_fd_ >= 0) {
        ::close(wake_fd_);
    }
}

void AnswerQueue::push(const Answer& answer) {
    bool queued = false;
    if (spilling_.load(std::memory_order_relaxed)) {
        // Once spilling, everything goes aside until the consumer clears it, keeping order.
        const std::lock_guard lock{spill_lock_};
        if (spilling_.load(std::memory_order_relaxed)) {
            spill_.push_back(answer);
            spilled_.fetch_add(1, std::memory_order_relaxed);
            aside_.fetch_add(1, std::memory_order_relaxed);
            queued = true;
        }
    }
    if (!queued) {
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
        if (tail - cached_head_ > mask_) {
            cached_head_ = head_.load(std::memory_order_acquire);
        }
        if (tail - cached_head_ > mask_) {
            const std::lock_guard lock{spill_lock_};
            spill_.push_back(answer);
            spilled_.fetch_add(1, std::memory_order_relaxed);
            aside_.fetch_add(1, std::memory_order_relaxed);
            spilling_.store(true, std::memory_order_release);
        } else {
            slots_[tail & mask_] = answer;
            tail_.store(tail + 1, std::memory_order_release);
        }
    }
    // Paired with `sleep`: either it sees what was pushed, or this sees it asleep.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (sleeping_.load(std::memory_order_relaxed) && sleeping_.exchange(false)) {
        if (wake_fd_ >= 0) {
            const std::uint64_t one = 1;
            [[maybe_unused]] const ssize_t written = ::write(wake_fd_, &one, sizeof(one));
        }
    }
}

std::size_t AnswerQueue::take(std::vector<Answer>& out, std::size_t most) {
    std::size_t taken = 0;
    std::uint64_t head = head_.load(std::memory_order_relaxed);
    const auto drain = [&](std::uint64_t tail) {
        while (head != tail && taken < most) {
            out.push_back(slots_[head & mask_]);
            ++head;
            ++taken;
        }
        head_.store(head, std::memory_order_release);
        return head == tail;
    };
    const bool ring_empty = drain(tail_.load(std::memory_order_acquire));
    if (!ring_empty || !spilling_.load(std::memory_order_acquire)) {
        return taken;
    }
    // Ring entries pushed before the spill began are older: drain them first.
    if (!drain(tail_.load(std::memory_order_acquire))) {
        return taken;
    }
    // Then the spill, capped at `most` so a busy round gives no more than a quiet one.
    while (taken < most) {
        if (backlog_at_ == backlog_.size()) {
            std::vector<Answer>{}.swap(backlog_);
            backlog_at_ = 0;
            const std::lock_guard lock{spill_lock_};
            backlog_.swap(spill_);
            if (backlog_.empty()) {
                spilling_.store(false, std::memory_order_release);
                break;
            }
        }
        const std::size_t n = std::min(most - taken, backlog_.size() - backlog_at_);
        const auto first = backlog_.begin() + static_cast<std::ptrdiff_t>(backlog_at_);
        out.insert(out.end(), first, first + static_cast<std::ptrdiff_t>(n));
        backlog_at_ += n;
        taken += n;
        aside_.fetch_sub(n, std::memory_order_relaxed);
    }
    return taken;
}

bool AnswerQueue::empty() const noexcept {
    return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire)
           && !spilling_.load(std::memory_order_acquire);
}

bool AnswerQueue::sleep() noexcept {
    sleeping_.store(true, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (!empty()) {
        sleeping_.store(false, std::memory_order_relaxed);
        return false;
    }
    return true;
}

void AnswerQueue::awake() noexcept {
    sleeping_.store(false, std::memory_order_relaxed);
}

void AnswerQueue::drain_wake() noexcept {
    if (wake_fd_ >= 0) {
        std::uint64_t count = 0;
        [[maybe_unused]] const ssize_t got = ::read(wake_fd_, &count, sizeof(count));
    }
}

} // namespace oeme::gateway
