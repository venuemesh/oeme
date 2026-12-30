// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace oeme::core {

/// Single-writer; percentiles report bucket lower bounds.
class LatencyHistogram {
public:
    static constexpr int kPrecisionBits = 6;
    static constexpr std::size_t kSubBuckets = std::size_t{1} << kPrecisionBits;

    static constexpr int kMagnitudes = 40;
    static constexpr std::size_t kBucketCount = kSubBuckets * (kMagnitudes + 1);

    void record(std::int64_t value) noexcept {
        if (value < 0) {
            value = 0;
        }
        const std::size_t bucket = index_of(value);
        ++counts_[bucket];
        ++total_;
        if (value > max_) {
            max_ = value;
        }
        if (value < min_) {
            min_ = value;
        }
        sum_ += value;
    }

    void reset() noexcept {
        counts_.fill(0);
        total_ = 0;
        sum_ = 0;
        max_ = 0;
        min_ = std::numeric_limits<std::int64_t>::max();
    }

    [[nodiscard]] std::uint64_t count() const noexcept { return total_; }
    [[nodiscard]] std::int64_t max() const noexcept { return max_; }
    [[nodiscard]] std::int64_t min() const noexcept { return total_ == 0 ? 0 : min_; }

    [[nodiscard]] double mean() const noexcept {
        return total_ == 0 ? 0.0 : static_cast<double>(sum_) / static_cast<double>(total_);
    }

    [[nodiscard]] std::int64_t percentile(double fraction) const noexcept {
        if (total_ == 0) {
            return 0;
        }
        if (fraction < 0.0) {
            fraction = 0.0;
        }
        if (fraction > 1.0) {
            fraction = 1.0;
        }

        // Rounded up: p99 of a hundred values is the hundredth, not the ninety-ninth.
        auto wanted = static_cast<std::uint64_t>(fraction * static_cast<double>(total_) + 0.999999);
        if (wanted == 0) {
            wanted = 1;
        }
        if (wanted > total_) {
            wanted = total_;
        }

        std::uint64_t seen = 0;
        for (std::size_t bucket = 0; bucket < kBucketCount; ++bucket) {
            seen += counts_[bucket];
            if (seen >= wanted) {
                return value_of(bucket);
            }
        }
        return max_;
    }

    void merge(const LatencyHistogram& other) noexcept {
        for (std::size_t bucket = 0; bucket < kBucketCount; ++bucket) {
            counts_[bucket] += other.counts_[bucket];
        }
        total_ += other.total_;
        sum_ += other.sum_;
        if (other.total_ != 0) {
            if (other.max_ > max_) {
                max_ = other.max_;
            }
            if (other.min_ < min_) {
                min_ = other.min_;
            }
        }
    }

    template <typename Visit>
    void for_each_bucket(Visit&& visit) const {
        for (std::size_t bucket = 0; bucket < kBucketCount; ++bucket) {
            if (counts_[bucket] != 0) {
                visit(value_of(bucket), counts_[bucket]);
            }
        }
    }

    [[nodiscard]] static std::int64_t bucket_floor(std::int64_t value) noexcept {
        return value_of(index_of(value < 0 ? 0 : value));
    }

    [[nodiscard]] static std::size_t index_of(std::int64_t value) noexcept {
        const auto bits = static_cast<std::uint64_t>(value);
        if (bits < kSubBuckets) {
            return static_cast<std::size_t>(bits);
        }

        const int magnitude = 63 - __builtin_clzll(bits);
        const int shift = magnitude - kPrecisionBits;
        if (magnitude > kMagnitudes) {
            return kBucketCount - 1;
        }

        // The leading one is implicit and subtracted off.
        const std::size_t sub = (bits >> shift) - kSubBuckets;
        return static_cast<std::size_t>(magnitude - kPrecisionBits + 1) * kSubBuckets + sub;
    }

    [[nodiscard]] static std::int64_t value_of(std::size_t bucket) noexcept {
        if (bucket < kSubBuckets) {
            return static_cast<std::int64_t>(bucket);
        }
        const std::size_t magnitude = bucket / kSubBuckets;
        const std::size_t sub = bucket % kSubBuckets;
        const int shift = static_cast<int>(magnitude) + kPrecisionBits - 1;
        return static_cast<std::int64_t>((sub + kSubBuckets) << (shift - kPrecisionBits));
    }

private:
    std::array<std::uint64_t, kBucketCount> counts_{};
    std::uint64_t total_ = 0;
    std::int64_t sum_ = 0;
    std::int64_t max_ = 0;
    std::int64_t min_ = std::numeric_limits<std::int64_t>::max();
};

} // namespace oeme::core
