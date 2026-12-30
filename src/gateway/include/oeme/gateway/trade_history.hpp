// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/wire/feed.hpp"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace oeme::gateway {

/// Trade numbers are the book's, so a standby builds the same history and can answer once
/// promoted. One writer at a time (feed thread or standby replay); any thread reads.
class TradeHistory {
public:
    explicit TradeHistory(std::size_t per_symbol);

    void record(std::int32_t symbol, const wire::TradeRecord& trade);
    void record(const core::OrderCommand& cmd, const core::EventPoolView& events);

    struct Replay {
        std::vector<wire::TradeRecord> trades;
        std::int64_t first = 0;
        std::int64_t next = 0; ///< when cut at `most`, the first not given
    };
    /// At most `most`, bounding the copy made under the lock.
    [[nodiscard]] Replay from(std::int32_t symbol,
                              std::int64_t from,
                              std::size_t most = std::numeric_limits<std::size_t>::max()) const;

    [[nodiscard]] std::size_t per_symbol() const noexcept { return per_symbol_; }

private:
    struct Ring {
        std::vector<wire::TradeRecord> slots;
        std::uint64_t written = 0;
    };

    std::size_t per_symbol_;
    mutable std::mutex mutex_;
    std::unordered_map<std::int32_t, Ring> rings_;
};

} // namespace oeme::gateway
