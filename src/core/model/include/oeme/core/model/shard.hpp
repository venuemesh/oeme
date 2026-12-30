// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/common/flat_map.hpp"

#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

namespace oeme::core {

/// Every shard sees every message and keeps the keys it owns.
struct ShardSpec {
    std::int32_t shard_id = 0;

    std::int32_t shard_mask = 0;

    [[nodiscard]] constexpr bool owns(std::int64_t key) const noexcept {
        return shard_mask == 0 || (key & shard_mask) == shard_id;
    }

    /// Reports the result of a command every shard acts on.
    [[nodiscard]] constexpr bool is_leader() const noexcept { return shard_id == 0; }

    [[nodiscard]] constexpr std::int32_t count() const noexcept { return shard_mask + 1; }

    [[nodiscard]] static constexpr ShardSpec of(std::int32_t shard_id, std::int32_t shard_count) {
        if (shard_count < 1 || (shard_count & (shard_count - 1)) != 0) {
            throw std::invalid_argument{"shard count must be a power of two"};
        }
        if (shard_id < 0 || shard_id >= shard_count) {
            throw std::invalid_argument{"shard id must be below the shard count"};
        }
        return ShardSpec{.shard_id = shard_id, .shard_mask = shard_count - 1};
    }

    friend bool operator==(const ShardSpec&, const ShardSpec&) = default;
};

// Every stage keeps its own copy, updated on its own thread, so no two threads share one.
class SymbolShards {
public:
    explicit SymbolShards(std::int32_t shard_mask = 0) : mask_{shard_mask} {}

    [[nodiscard]] std::int32_t owner(std::int64_t symbol) const noexcept {
        if (static_cast<std::uint64_t>(symbol) < dense_.size()) {
            const std::uint8_t shard = dense_[static_cast<std::size_t>(symbol)];
            return shard == kByBits ? static_cast<std::int32_t>(symbol & mask_) : shard;
        }
        if (!sparse_.empty()) {
            if (const std::uint8_t* found = sparse_.find(static_cast<std::int32_t>(symbol))) {
                return *found;
            }
        }
        return static_cast<std::int32_t>(symbol & mask_);
    }

    /// One answer for every stage that applies the MOVE_SYMBOL.
    [[nodiscard]] static constexpr CommandResultCode check_move(std::int64_t symbol,
                                                                std::int64_t shard,
                                                                std::int32_t shard_mask) noexcept {
        if (symbol < 0 || symbol > std::numeric_limits<std::int32_t>::max()) {
            return CommandResultCode::INVALID_SYMBOL;
        }
        if (shard < 0 || shard > shard_mask) {
            return CommandResultCode::MATCHING_INVALID_SHARD;
        }
        return CommandResultCode::SUCCESS;
    }

    /// Precondition: `check_move` accepted it.
    void assign(std::int32_t symbol, std::int32_t shard) {
        const bool by_bits = (symbol & mask_) == shard;
        if (symbol < kDenseLimit) {
            const auto at = static_cast<std::size_t>(symbol);
            if (at >= dense_.size()) {
                if (by_bits) {
                    return;
                }
                dense_.resize(at + 1, kByBits);
            }
            dense_[at] = by_bits ? kByBits : static_cast<std::uint8_t>(shard);
        } else if (by_bits) {
            static_cast<void>(sparse_.erase(symbol));
        } else {
            static_cast<void>(sparse_.insert_or_assign(symbol, static_cast<std::uint8_t>(shard)));
        }
    }

    void apply(OrderCommandType command, std::int64_t symbol, std::int64_t shard) {
        if (command == OrderCommandType::RESET) {
            clear();
        } else if (command == OrderCommandType::MOVE_SYMBOL
                   && check_move(symbol, shard, mask_) == CommandResultCode::SUCCESS) {
            assign(static_cast<std::int32_t>(symbol), static_cast<std::int32_t>(shard));
        }
    }

    void clear() noexcept {
        dense_.clear();
        sparse_.clear();
    }

    /// Ascending below `kDenseLimit`, unordered above.
    template <typename Fn>
    void for_each_moved(Fn&& fn) const {
        for (std::size_t at = 0; at < dense_.size(); ++at) {
            if (dense_[at] != kByBits) {
                fn(static_cast<std::int32_t>(at), static_cast<std::int32_t>(dense_[at]));
            }
        }
        sparse_.for_each([&fn](std::int32_t symbol, std::uint8_t shard) {
            fn(symbol, static_cast<std::int32_t>(shard));
        });
    }
    [[nodiscard]] std::size_t moved_count() const {
        std::size_t count = 0;
        for_each_moved([&count](std::int32_t, std::int32_t) { ++count; });
        return count;
    }

    [[nodiscard]] std::int32_t shard_mask() const noexcept { return mask_; }

    static constexpr std::int32_t kDenseLimit = 1 << 20;

private:
    // Shard numbers stay below it, since the grouping stage's one-byte note already uses 0xFF.
    static constexpr std::uint8_t kByBits = 0xFF;

    std::int32_t mask_;
    std::vector<std::uint8_t> dense_;
    FlatMap<std::int32_t, std::uint8_t> sparse_;
};

} // namespace oeme::core
