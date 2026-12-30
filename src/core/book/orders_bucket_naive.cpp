// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/orders_bucket_naive.hpp"

#include <algorithm>

namespace oeme::core {

void OrdersBucketNaive::put(const Order& order, IcebergSlice slice) {
    total_volume_ += shown(order, slice);
    entries_.push_back(order);
    slices_.push_back(slice);
}

std::optional<Order> OrdersBucketNaive::remove(std::int64_t order_id, std::int64_t uid) {
    const auto it = std::ranges::find_if(
        entries_, [order_id](const Order& order) noexcept { return order.order_id == order_id; });

    if (it == entries_.end() || it->uid != uid) {
        // A foreign order reads as unknown, so probing cannot reveal whether an id exists.
        return std::nullopt;
    }

    const auto at = it - entries_.begin();
    const Order removed = *it;
    total_volume_ -= shown(removed, slices_[static_cast<std::size_t>(at)]);
    entries_.erase(it);
    slices_.erase(slices_.begin() + at);
    return removed;
}

Order* OrdersBucketNaive::find(std::int64_t order_id) noexcept {
    const auto it = std::ranges::find_if(
        entries_, [order_id](const Order& order) noexcept { return order.order_id == order_id; });
    return it == entries_.end() ? nullptr : &*it;
}

const Order* OrdersBucketNaive::find(std::int64_t order_id) const noexcept {
    const auto it = std::ranges::find_if(
        entries_, [order_id](const Order& order) noexcept { return order.order_id == order_id; });
    return it == entries_.end() ? nullptr : &*it;
}

IcebergSlice* OrdersBucketNaive::find_slice(std::int64_t order_id) noexcept {
    for (std::size_t i = 0; i < entries_.size(); ++i) {
        if (entries_[i].order_id == order_id) {
            return slices_[i].display_size > 0 ? &slices_[i] : nullptr;
        }
    }
    return nullptr;
}

const IcebergSlice* OrdersBucketNaive::find_slice(std::int64_t order_id) const noexcept {
    for (std::size_t i = 0; i < entries_.size(); ++i) {
        if (entries_[i].order_id == order_id) {
            return slices_[i].display_size > 0 ? &slices_[i] : nullptr;
        }
    }
    return nullptr;
}

std::int64_t OrdersBucketNaive::executable_volume() const noexcept {
    std::int64_t sum = 0;
    for (const Order& order : entries_) {
        sum += order.remaining();
    }
    return sum;
}

std::int64_t OrdersBucketNaive::match(std::int64_t volume_to_collect,
                                      const Order& taker,
                                      MatcherEventPool& pool,
                                      EventChain& chain,
                                      std::vector<std::int64_t>& removed_ids,
                                      SelfTradePrevention stp,
                                      bool& cancelled_incoming) {
    std::int64_t matched = 0;
    // Entries completed, removed or sent to the back always form a prefix.
    std::size_t consumed = 0;

    // By index: a refilled iceberg is appended during the loop and must be reached again.
    for (std::size_t i = 0; i < entries_.size(); ++i) {
        if (volume_to_collect <= 0) {
            break;
        }
        Order& maker = entries_[i];
        IcebergSlice& slice = slices_[i];

        if (prevents(stp) && maker.uid == taker.uid) {
            if (cancels_incoming(stp)) {
                cancelled_incoming = true;
            }
            if (!cancels_resting(stp)) {
                break;
            }

            const EventRef event = pool.acquire();
            MatcherTradeEvent& cancelled = pool[event];
            cancelled.event_type = MatcherEventType::SELF_TRADE_CANCEL;
            cancelled.matched_order_id = maker.order_id;
            cancelled.matched_order_uid = maker.uid;
            cancelled.matched_order_completed = true;
            cancelled.price = maker.price;
            cancelled.size = maker.remaining();
            cancelled.bidder_hold_price = maker.reserve_bid_price;
            chain.append(pool, event);

            total_volume_ -= shown(maker, slice);
            removed_ids.push_back(maker.order_id);
            ++consumed;
            if (cancelled_incoming) {
                break;
            }
            continue;
        }

        const std::int64_t v = std::min(volume_to_collect, shown(maker, slice));
        maker.filled += v;
        matched += v;
        volume_to_collect -= v;
        total_volume_ -= v;
        const bool is_iceberg = slice.display_size > 0;
        if (is_iceberg) {
            slice.visible -= v;
        }

        const bool maker_completed = maker.is_complete();

        const std::int64_t bidder_hold_price =
            maker.action == OrderAction::ASK ? taker.reserve_bid_price : maker.reserve_bid_price;

        const EventRef event = pool.acquire();
        MatcherTradeEvent& trade = pool[event];
        trade.event_type = MatcherEventType::TRADE;
        trade.matched_order_id = maker.order_id;
        trade.matched_order_uid = maker.uid;
        trade.matched_order_completed = maker_completed;
        // The caller passes the taker's whole remaining size, not this level's share.
        trade.active_order_completed = volume_to_collect == 0;
        trade.price = maker.price;
        trade.size = v;
        trade.bidder_hold_price = bidder_hold_price;
        chain.append(pool, event);

        if (maker_completed) {
            removed_ids.push_back(maker.order_id);
            ++consumed;
            continue;
        }
        if (is_iceberg && slice.visible == 0) {
            // Copied first: appending may move the vectors.
            const Order refilled = maker;
            const IcebergSlice next{.display_size = slice.display_size,
                                    .visible = std::min(slice.display_size, refilled.remaining())};
            ++consumed;
            put(refilled, next);
            continue;
        }
        break;
    }

    if (consumed > 0) {
        entries_.erase(entries_.begin(), entries_.begin() + static_cast<std::ptrdiff_t>(consumed));
        slices_.erase(slices_.begin(), slices_.begin() + static_cast<std::ptrdiff_t>(consumed));
    }

    return matched;
}

bool OrdersBucketNaive::fill_front(std::int64_t size) {
    Order& order = entries_.front();
    IcebergSlice& slice = slices_.front();
    const std::int64_t shown_before = shown(order, slice);
    if (size == order.remaining()) {
        total_volume_ -= shown_before;
        entries_.erase(entries_.begin());
        slices_.erase(slices_.begin());
        return true;
    }
    order.filled += size;
    if (slice.display_size > 0) {
        slice.visible = slice.visible > size ? slice.visible - size
                                             : std::min(slice.display_size, order.remaining());
    }
    total_volume_ += shown(order, slice) - shown_before;
    return false;
}

bool OrdersBucketNaive::validate_internal_state() const noexcept {
    if (slices_.size() != entries_.size()) {
        return false;
    }
    std::int64_t sum = 0;
    for (std::size_t i = 0; i < entries_.size(); ++i) {
        const Order& order = entries_[i];
        if (order.price != price_) {
            return false;
        }
        if (order.remaining() <= 0) {
            return false;
        }
        if (slices_[i].display_size != 0 && !slices_[i].fits(order.remaining())) {
            return false;
        }
        sum += shown(order, slices_[i]);
    }
    return sum == total_volume_;
}

} // namespace oeme::core
