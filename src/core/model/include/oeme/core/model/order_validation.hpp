// SPDX-License-Identifier: Apache-2.0

#pragma once

// Every amount one order can produce must fit in 64 bits; sums over fills then fit because each
// term was held against a real balance.

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/core_command.hpp"
#include "oeme/core/model/order.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>
#include <limits>
#include <optional>

namespace oeme::core {

[[nodiscard]] constexpr std::optional<std::int64_t> checked_mul(std::int64_t a,
                                                                std::int64_t b) noexcept {
    std::int64_t out = 0;
    if (__builtin_mul_overflow(a, b, &out)) {
        return std::nullopt;
    }
    return out;
}

[[nodiscard]] constexpr std::optional<std::int64_t> checked_add(std::int64_t a,
                                                                std::int64_t b) noexcept {
    std::int64_t out = 0;
    if (__builtin_add_overflow(a, b, &out)) {
        return std::nullopt;
    }
    return out;
}

/// Unbounded for a budget order, whose price is a total.
[[nodiscard]] constexpr std::int64_t reach_limit(OrderAction action,
                                                 OrderType type,
                                                 std::int64_t price) noexcept {
    if (type == OrderType::FOK_BUDGET || type == OrderType::IOC_BUDGET) {
        return action == OrderAction::BID ? std::numeric_limits<std::int64_t>::max()
                                          : std::numeric_limits<std::int64_t>::min();
    }
    return price;
}

/// INT64_MIN on overflow, so the change is refused as too small.
[[nodiscard]] constexpr std::int64_t changed_size(std::int64_t size, std::int64_t change) noexcept {
    std::int64_t out = 0;
    return __builtin_add_overflow(size, change, &out) ? std::numeric_limits<std::int64_t>::min()
                                                      : out;
}

/// Saturates at INT64_MAX, which exceeds any budget.
[[nodiscard]] constexpr std::int64_t saturating_add_lots(std::int64_t total,
                                                         std::int64_t size,
                                                         std::int64_t price) noexcept {
    const auto cost = checked_mul(size, price);
    const auto sum = cost.has_value() ? checked_add(total, *cost) : std::nullopt;
    return sum.value_or(std::numeric_limits<std::int64_t>::max());
}

[[nodiscard]] constexpr std::optional<std::int64_t> checked_lots(std::int64_t size,
                                                                 std::int64_t price,
                                                                 std::int64_t scale,
                                                                 std::int64_t fee) noexcept {
    const auto per_lot = checked_mul(price, scale);
    if (!per_lot.has_value()) {
        return std::nullopt;
    }
    const auto with_fee = checked_add(*per_lot, fee);
    if (!with_fee.has_value()) {
        return std::nullopt;
    }
    return checked_mul(size, *with_fee);
}

[[nodiscard]] constexpr bool is_budget_type(OrderType type) noexcept {
    return type == OrderType::FOK_BUDGET || type == OrderType::IOC_BUDGET;
}

/// In basis points every price does.
[[nodiscard]] constexpr bool ask_covers_fee(std::int64_t price,
                                            const CoreSymbolSpecification& spec) noexcept {
    const auto proceeds = checked_mul(price, spec.quote_scale_k);
    return spec.fees_in_bps() || !proceeds.has_value() || *proceeds >= spec.taker_fee;
}

/// `price` is the held price, or a budget order's total.
[[nodiscard]] constexpr CommandResultCode check_amounts(const CoreSymbolSpecification& spec,
                                                        OrderAction action,
                                                        OrderType type,
                                                        std::int64_t size,
                                                        std::int64_t price) noexcept {
    bool fits = true;

    if (spec.is_futures()) {
        fits = checked_lots(size, price, spec.quote_scale_k, 0).has_value();
    } else if (is_budget_type(type)) {
        // `budget_fee_hold` saturates.
        const auto total = checked_mul(price, spec.quote_scale_k);
        const std::int64_t fees = total.has_value() ? spec.budget_fee_hold(size, price)
                                                    : std::numeric_limits<std::int64_t>::max();
        fits = total.has_value() && fees != std::numeric_limits<std::int64_t>::max()
               && checked_add(*total, fees).has_value()
               && (action == OrderAction::BID || checked_mul(size, spec.base_scale_k).has_value());
    } else if (action == OrderAction::BID) {
        fits =
            checked_mul(price, spec.quote_scale_k).has_value()
            && checked_lots(size, price, spec.quote_scale_k, spec.taker_fee_at(price)).has_value();
    } else {
        // Held in base, paid in quote: both must fit.
        fits = checked_mul(size, spec.base_scale_k).has_value()
               && checked_lots(size, price, spec.quote_scale_k, 0).has_value();
    }

    return fits ? CommandResultCode::SUCCESS : CommandResultCode::ORDER_AMOUNT_OVERFLOW;
}

[[nodiscard]] constexpr CommandResultCode check_rules(const CoreSymbolSpecification& spec,
                                                      bool budget,
                                                      std::int64_t size,
                                                      std::int64_t price,
                                                      bool market = false) noexcept {
    if (!spec.has_rules()) {
        return CommandResultCode::SUCCESS;
    }
    if (spec.max_order_size != 0 && size > spec.max_order_size) {
        return CommandResultCode::INVALID_ORDER_SIZE;
    }
    if (!budget && !market && spec.price_tick > 1 && price % spec.price_tick != 0) {
        return CommandResultCode::INVALID_PRICE_STEP;
    }
    if (!budget && !market
        && ((spec.min_price != 0 && price < spec.min_price)
            || (spec.max_price != 0 && price > spec.max_price))) {
        return CommandResultCode::PRICE_OUTSIDE_BAND;
    }
    if (spec.max_order_notional != 0 && !(market && price == 0)) {
        const auto notional = budget ? checked_mul(price, spec.quote_scale_k)
                                     : checked_lots(size, price, spec.quote_scale_k, 0);
        if (!notional.has_value() || *notional > spec.max_order_notional) {
            return CommandResultCode::ORDER_NOTIONAL_OVER_LIMIT;
        }
    }
    return CommandResultCode::SUCCESS;
}

struct PriceBand {
    std::int64_t low = 0;
    std::int64_t high = 0;
    bool on = false;

    [[nodiscard]] constexpr bool admits(std::int64_t price) const noexcept {
        return !on || (price >= low && price <= high);
    }

    [[nodiscard]] constexpr std::int64_t clamp(OrderAction action,
                                               std::int64_t price) const noexcept {
        if (!on) {
            return price;
        }
        return action == OrderAction::BID ? (price > high ? high : price)
                                          : (price < low ? low : price);
    }
};

[[nodiscard]] constexpr PriceBand dynamic_band(std::int32_t band_bps,
                                               std::int64_t reference,
                                               std::int64_t tick = 0) noexcept {
    if (band_bps == 0 || reference <= 0) {
        return PriceBand{};
    }
    // reference * bps / 10000 in two parts that cannot overflow: the first is at most the
    // reference, the second under 10^8.
    const std::int64_t width =
        reference / 10'000 * band_bps + reference % 10'000 * band_bps / 10'000;
    std::int64_t high = 0;
    if (__builtin_add_overflow(reference, width, &high)) {
        high = INT64_MAX;
    }
    std::int64_t low = reference - width;
    if (tick > 1) {
        // Inward, so a price clamped to an edge is on the tick.
        low = (low + tick - 1) / tick * tick;
        high = high / tick * tick;
    }
    return PriceBand{.low = low, .high = high, .on = true};
}

/// Reduce-only is judged against the position later.
[[nodiscard]] inline CommandResultCode validate_order_flags(const CoreCommand& cmd,
                                                            const CoreSymbolSpecification& spec,
                                                            std::uint8_t flags) noexcept {
    if ((flags & ~order_flags::kKnown) != 0) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if ((flags & order_flags::kReduceOnly) != 0 && !spec.is_futures()) {
        return CommandResultCode::RISK_REDUCE_ONLY;
    }
    if ((flags & order_flags::kDay) != 0 && cmd.order_type != OrderType::GTC
        && !is_stop(cmd.order_type)) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if ((flags & (order_flags::kTrailing | order_flags::kMarkTrigger)) != 0
        && !is_stop(cmd.order_type)) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if ((flags & order_flags::kMarkTrigger) != 0 && !spec.is_futures()) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    return CommandResultCode::SUCCESS;
}

/// Funds are judged afterwards.
[[nodiscard]] inline CommandResultCode validate_new_order(
    const CoreCommand& cmd,
    const CoreSymbolSpecification& spec) noexcept {
    if (!from_code<OrderAction>(to_code(cmd.action)).has_value()
        || !from_code<OrderType>(to_code(cmd.order_type)).has_value()) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if (cmd.size <= 0) {
        return CommandResultCode::INVALID_ORDER_SIZE;
    }
    const bool market = cmd.order_type == OrderType::MARKET;
    if (market) {
        if (cmd.price != 0) {
            return CommandResultCode::INVALID_ORDER_PRICE;
        }
        if (spec.band_bps == 0) {
            return CommandResultCode::INVALID_ORDER_TYPE;
        }
    } else if (cmd.price <= 0) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    if (!from_code<SelfTradePrevention>(to_code(cmd.stp())).has_value()) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if (cmd.post_only() && cmd.order_type != OrderType::GTC) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if (cmd.display_size() < 0) {
        return CommandResultCode::INVALID_ORDER_SIZE;
    }
    if (cmd.display_size() > 0 && cmd.order_type != OrderType::GTC) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if (is_stop(cmd.order_type) ? cmd.stop_price() <= 0 : cmd.stop_price() != 0) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    if (is_stop(cmd.order_type) && spec.price_tick > 1 && cmd.stop_price() % spec.price_tick != 0) {
        return CommandResultCode::INVALID_PRICE_STEP;
    }
    if (cmd.expire_time() < 0
        || (cmd.expire_time() > 0 && cmd.order_type != OrderType::GTC
            && !is_stop(cmd.order_type))) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    if (const std::uint8_t flags = cmd.order_flags(); flags != 0) [[unlikely]] {
        if (const CommandResultCode refused = validate_order_flags(cmd, spec, flags);
            refused != CommandResultCode::SUCCESS) {
            return refused;
        }
    }

    // A spot bid is held at its reserve price (at least the limit, per risk); check the larger.
    std::int64_t held_at = cmd.price;
    if (spec.is_spot() && cmd.action == OrderAction::BID && !is_budget_type(cmd.order_type)
        && cmd.reserve_bid_price > held_at) {
        held_at = cmd.reserve_bid_price;
    }
    const CommandResultCode amounts =
        check_amounts(spec, cmd.action, cmd.order_type, cmd.size, held_at);
    if (amounts != CommandResultCode::SUCCESS) {
        return amounts;
    }
    return check_rules(spec, is_budget_type(cmd.order_type), cmd.size, market ? held_at : cmd.price,
                       market);
}

[[nodiscard]] constexpr std::int64_t market_cap(const CoreSymbolSpecification& spec,
                                                PriceBand band,
                                                OrderAction action,
                                                std::int64_t reserve_bid_price) noexcept {
    if (action == OrderAction::BID) {
        return spec.is_spot() && reserve_bid_price < band.high ? reserve_bid_price : band.high;
    }
    std::int64_t floor = band.low;
    if (spec.is_spot()) {
        const std::int64_t fee_floor = spec.fee_floor();
        floor = fee_floor > floor ? fee_floor : floor;
    }
    return floor < 1 ? 1 : floor;
}

template <typename Command>
[[nodiscard]] constexpr bool replaces_in_place_only(const Command& cmd) noexcept {
    return cmd.size <= 0
           && (cmd.result_code == CommandResultCode::USER_MGMT_USER_SUSPENDED
               || cmd.result_code == CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY);
}

// A spot bid's amounts are bounded by its reserve price, checked at placement.
[[nodiscard]] constexpr CommandResultCode validate_move(const CoreSymbolSpecification& spec,
                                                        OrderAction action,
                                                        std::int64_t size,
                                                        std::int64_t price) noexcept {
    if (price <= 0) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    if (const CommandResultCode rules = check_rules(spec, false, size, price);
        rules != CommandResultCode::SUCCESS) {
        return rules;
    }
    if (spec.is_spot() && action == OrderAction::BID) {
        return CommandResultCode::SUCCESS;
    }
    const CommandResultCode amounts = check_amounts(spec, action, OrderType::GTC, size, price);
    if (amounts != CommandResultCode::SUCCESS) {
        return amounts;
    }
    if (spec.is_spot() && !ask_covers_fee(price, spec)) {
        return CommandResultCode::RISK_ASK_PRICE_LOWER_THAN_FEE;
    }
    return CommandResultCode::SUCCESS;
}

template <typename Command, typename BandAdmits, typename WouldTrade>
[[nodiscard]] constexpr CommandResultCode check_change(const CoreSymbolSpecification& spec,
                                                       SizeIncreasePolicy policy,
                                                       const Command& command,
                                                       const Order& order,
                                                       std::int64_t new_size,
                                                       std::int64_t new_price,
                                                       const BandAdmits& band_admits,
                                                       const WouldTrade& would_trade) {
    if (order.action != command.action
        || (command.size > 0 && spec.is_spot() && order.action == OrderAction::BID
            && command.reserve_bid_price != order.reserve_bid_price)) {
        return CommandResultCode::MATCHING_ORDER_MISMATCH;
    }
    if (new_size <= order.filled) {
        return CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE;
    }
    // A reduce-only order was judged at its size; more lots could open a position.
    if (command.size > 0 && (policy == SizeIncreasePolicy::REJECT || order.reduce_only())) {
        return CommandResultCode::MATCHING_SIZE_INCREASE_REFUSED;
    }
    if (const CommandResultCode bounds = validate_move(spec, order.action, new_size, new_price);
        bounds != CommandResultCode::SUCCESS) {
        return bounds;
    }
    if (spec.is_spot() && order.action == OrderAction::BID && new_price > order.reserve_bid_price) {
        return CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT;
    }
    if (new_price != order.price && !band_admits(new_price)) {
        return CommandResultCode::PRICE_OUTSIDE_BAND;
    }
    if (order.post_only && new_price != order.price && would_trade(order.action, new_price)) {
        return CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE;
    }
    return CommandResultCode::SUCCESS;
}

} // namespace oeme::core
