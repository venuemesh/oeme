// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/latency_histogram.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>

namespace oeme::core {

/// One writer; a reader sees each bucket untorn, though buckets may be a few values apart.
class LiveHistogram {
public:
    static constexpr std::size_t kBucketCount = LatencyHistogram::kBucketCount;

    void record(std::int64_t value) noexcept {
        if (value < 0) {
            value = 0;
        }
        bump(counts_[LatencyHistogram::index_of(value)], 1);
        bump(sum_, static_cast<std::uint64_t>(value));
    }

    [[nodiscard]] std::uint64_t count() const noexcept {
        std::uint64_t total = 0;
        for (const std::atomic<std::uint64_t>& bucket : counts_) {
            total += bucket.load(std::memory_order_relaxed);
        }
        return total;
    }

    [[nodiscard]] std::uint64_t sum() const noexcept {
        return sum_.load(std::memory_order_relaxed);
    }

    /// Prometheus `le` buckets: a bucket counts at a bound when its lower bound does.
    std::uint64_t cumulative(std::span<const std::int64_t> bounds,
                             std::span<std::uint64_t> counts) const noexcept {
        std::size_t at = 0;
        std::uint64_t seen = 0;
        for (std::size_t bucket = 0; bucket < kBucketCount; ++bucket) {
            const std::int64_t floor = LatencyHistogram::value_of(bucket);
            while (at < bounds.size() && floor > bounds[at]) {
                counts[at++] = seen;
            }
            seen += counts_[bucket].load(std::memory_order_relaxed);
        }
        while (at < bounds.size()) {
            counts[at++] = seen;
        }
        return seen;
    }

private:
    static void bump(std::atomic<std::uint64_t>& counter, std::uint64_t by) noexcept {
        counter.store(counter.load(std::memory_order_relaxed) + by, std::memory_order_relaxed);
    }

    std::array<std::atomic<std::uint64_t>, kBucketCount> counts_{};
    std::atomic<std::uint64_t> sum_{0};
};

} // namespace oeme::core
