// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/live_histogram.hpp"
#include "oeme/core/model/enums.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

namespace oeme::core {

namespace counters_detail {

// One writer per counter: a relaxed load and store suffice, and reads are never torn.
inline void add(std::atomic<std::uint64_t>& counter, std::uint64_t by) noexcept {
    counter.store(counter.load(std::memory_order_relaxed) + by, std::memory_order_relaxed);
}

} // namespace counters_detail

class AnswerCounts {
public:
    static constexpr std::size_t kCommands = EnumTraits<OrderCommandType>::entries.size() + 1;
    static constexpr std::size_t kResults = EnumTraits<CommandResultCode>::entries.size() + 1;

    void count(OrderCommandType command, CommandResultCode result) noexcept {
        counters_detail::add(cells_[command_index(command) * kResults + result_index(result)], 1);
    }

    [[nodiscard]] std::uint64_t at(std::size_t command, std::size_t result) const noexcept {
        return cells_[command * kResults + result].load(std::memory_order_relaxed);
    }

    [[nodiscard]] static std::string_view command_name(std::size_t command) noexcept {
        return command + 1 < kCommands ? EnumTraits<OrderCommandType>::entries[command].name
                                       : "OTHER";
    }
    [[nodiscard]] static std::string_view result_name(std::size_t result) noexcept {
        return result + 1 < kResults ? EnumTraits<CommandResultCode>::entries[result].name
                                     : "OTHER";
    }

    [[nodiscard]] static std::size_t command_index(OrderCommandType command) noexcept {
        return kCommandIndex[static_cast<std::uint8_t>(to_code(command))];
    }
    [[nodiscard]] static std::size_t result_index(CommandResultCode result) noexcept {
        const std::int32_t code = to_code(result);
        if (code < kLowestResult || code > kHighestResult) {
            return kResults - 1;
        }
        return kResultIndex[static_cast<std::size_t>(code - kLowestResult)];
    }

private:
    static constexpr std::int32_t kLowestResult = -9999;
    static constexpr std::int32_t kHighestResult = 110;

    static constexpr std::array<std::uint8_t, 256> kCommandIndex = [] {
        std::array<std::uint8_t, 256> table{};
        table.fill(static_cast<std::uint8_t>(kCommands - 1));
        const auto& entries = EnumTraits<OrderCommandType>::entries;
        for (std::size_t i = 0; i < entries.size(); ++i) {
            table[static_cast<std::uint8_t>(entries[i].code)] = static_cast<std::uint8_t>(i);
        }
        return table;
    }();

    static constexpr std::array<std::uint8_t, kHighestResult - kLowestResult + 1> kResultIndex =
        [] {
            std::array<std::uint8_t, kHighestResult - kLowestResult + 1> table{};
            table.fill(static_cast<std::uint8_t>(kResults - 1));
            const auto& entries = EnumTraits<CommandResultCode>::entries;
            for (std::size_t i = 0; i < entries.size(); ++i) {
                table[static_cast<std::size_t>(entries[i].code - kLowestResult)] =
                    static_cast<std::uint8_t>(i);
            }
            return table;
        }();

    static_assert(kCommands < 256 && kResults < 256, "an index is a byte");

    std::array<std::atomic<std::uint64_t>, kCommands * kResults> cells_{};
};

struct alignas(64) TradeCounts {
    std::atomic<std::uint64_t> trades{0};
    std::atomic<std::uint64_t> size{0};
};

/// Claim-to-answer time, one sequence in `2^shift`. An entry is reused only a lap later,
/// which producers cannot reach before the results stage has read it.
class AnswerLatency {
public:
    /// `shift` < 0: nothing is sampled.
    AnswerLatency(std::size_t capacity, int shift)
        : shift_{shift < 0 ? 0 : shift},
          on_{shift >= 0},
          mask_{(std::int64_t{1} << shift_) - 1},
          entries_{capacity >> static_cast<unsigned>(shift_) == 0
                       ? 1
                       : capacity >> static_cast<unsigned>(shift_)},
          entry_mask_{entries_ - 1},
          stamps_{std::make_unique<std::uint64_t[]>(entries_)} {}

    [[nodiscard]] bool on() const noexcept { return on_; }
    [[nodiscard]] bool sampled(std::int64_t sequence) const noexcept {
        return (sequence & mask_) == 0;
    }

    void stamp(std::int64_t lo, std::int64_t hi, std::uint64_t ticks) noexcept {
        for (std::int64_t sequence = (lo + mask_) & ~mask_; sequence <= hi; sequence += mask_ + 1) {
            stamps_[entry(sequence)] = ticks;
        }
    }

    void answered(std::int64_t sequence, std::uint64_t now) noexcept {
        histogram_.record(static_cast<std::int64_t>(now - stamps_[entry(sequence)]));
    }

    /// In ticks (`platform::ticks`).
    [[nodiscard]] const LiveHistogram& histogram() const noexcept { return histogram_; }

private:
    [[nodiscard]] std::size_t entry(std::int64_t sequence) const noexcept {
        return (static_cast<std::size_t>(sequence) >> static_cast<unsigned>(shift_)) & entry_mask_;
    }

    int shift_;
    bool on_;
    std::int64_t mask_;
    std::size_t entries_;
    std::size_t entry_mask_;
    std::unique_ptr<std::uint64_t[]> stamps_;
    LiveHistogram histogram_;
};

} // namespace oeme::core
