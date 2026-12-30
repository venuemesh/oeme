// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/order.hpp"

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace oeme::core {

class OrdersBucketNaive {
public:
    explicit OrdersBucketNaive(std::int64_t price) noexcept : price_{price} {}

    [[nodiscard]] std::int64_t price() const noexcept { return price_; }

    [[nodiscard]] std::int64_t total_volume() const noexcept { return total_volume_; }

    [[nodiscard]] std::size_t num_orders() const noexcept { return entries_.size(); }
    [[nodiscard]] bool empty() const noexcept { return entries_.empty(); }

    void put(const Order& order, IcebergSlice slice = {});

    /// Refuses an order owned by another user.
    [[nodiscard]] std::optional<Order> remove(std::int64_t order_id, std::int64_t uid);

    void reduce_volume(std::int64_t amount) noexcept { total_volume_ -= amount; }

    [[nodiscard]] IcebergSlice* find_slice(std::int64_t order_id) noexcept;
    [[nodiscard]] const IcebergSlice* find_slice(std::int64_t order_id) const noexcept;

    /// Includes iceberg hidden lots.
    [[nodiscard]] std::int64_t executable_volume() const noexcept;

    [[nodiscard]] Order* find(std::int64_t order_id) noexcept;
    [[nodiscard]] const Order* find(std::int64_t order_id) const noexcept;

    std::int64_t match(std::int64_t volume_to_collect,
                       const Order& taker,
                       MatcherEventPool& pool,
                       EventChain& chain,
                       std::vector<std::int64_t>& removed_ids,
                       SelfTradePrevention stp,
                       bool& cancelled_incoming);

    [[nodiscard]] std::span<const Order> orders() const noexcept { return entries_; }

    /// Uncross fill: hidden lots trade too, and a partly filled order keeps its place.
    bool fill_front(std::int64_t size);

    [[nodiscard]] bool validate_internal_state() const noexcept;

private:
    std::int64_t price_;
    std::int64_t total_volume_ = 0;
    std::vector<Order> entries_;
    /// Parallel to `entries_`.
    std::vector<IcebergSlice> slices_;

    [[nodiscard]] static std::int64_t shown(const Order& order,
                                            const IcebergSlice& slice) noexcept {
        return slice.display_size > 0 ? slice.visible : order.remaining();
    }
};

} // namespace oeme::core
