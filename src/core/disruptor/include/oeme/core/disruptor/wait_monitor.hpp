// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>

namespace oeme::core {

class WaitMonitor {
public:
    template <typename Predicate>
    void wait_once(Predicate should_wait, std::chrono::nanoseconds timeout) {
        std::unique_lock<std::mutex> lock{mutex_};
        // Counted before the test, and fenced, so that a signaller who finds no
        // waiter is one whose publication this test is bound to see.
        waiters_.fetch_add(1, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (should_wait()) {
            condition_.wait_for(lock, timeout);
        }
        waiters_.fetch_sub(1, std::memory_order_relaxed);
    }

    /// The fence pairs with `wait_once`'s: either this sees the waiter's count, or its test sees
    /// this publication. The lock keeps the wakeup from overtaking a waiter between test and wait.
    void signal_all() noexcept {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (waiters_.load(std::memory_order_relaxed) == 0) {
            return;
        }
        {
            const std::lock_guard<std::mutex> lock{mutex_};
        }
        condition_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable condition_;
    std::atomic<int> waiters_{0};
};

} // namespace oeme::core
