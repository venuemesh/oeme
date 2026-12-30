// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace oeme::core {

struct MarginPerLot {
    std::int64_t buy = 0;
    std::int64_t sell = 0;

    [[nodiscard]] constexpr std::int64_t on(PositionDirection direction) const noexcept {
        return direction == PositionDirection::SHORT ? sell : buy;
    }
};

/// Immutable once registered; the trading rules sit in the second cache line.
struct alignas(64) CoreSymbolSpecification {
    std::int64_t base_scale_k = 0; ///< base-currency units in one lot
    std::int64_t quote_scale_k = 0; ///< quote-currency units in one price step; 1 for futures
    /// Quote units per lot, or basis points of a lot's value under FeeMode::BPS.
    std::int64_t taker_fee = 0;
    std::int64_t maker_fee = 0; ///< negative: a rebate
    std::int64_t margin_buy = 0; ///< quote units per lot, futures only
    std::int64_t margin_sell = 0; ///< quote units per lot, futures only

    std::int32_t symbol_id = 0; ///< also the matching shard key
    std::int32_t base_currency = 0;
    std::int32_t quote_currency = 0; ///< also the settlement currency

    SymbolType type = SymbolType::CURRENCY_EXCHANGE_PAIR;

    /// Decided at registration: 0 undecided, 1 no rules, 2 some; not hashed.
    std::int8_t rules_known = 0;

    /// Of the opening margin; 0 means never liquidated.
    std::int16_t maintenance_margin_bps = 0;

    // Order limits; every one is off at 0.
    std::int64_t max_order_size = 0;
    /// Quote units; for a budget order, its budget.
    std::int64_t max_order_notional = 0;
    std::int64_t min_price = 0;
    std::int64_t max_price = 0;
    std::int32_t band_bps = 0; ///< around the book's last trade
    std::int32_t max_orders = 0; ///< orders and stops in the book
    /// In price steps; 0 and 1 are no rule.
    std::int64_t price_tick = 0;
    /// 0-63, for account class permissions; not a rule for `has_rules`.
    std::uint8_t group = 0;
    FeeMode fee_mode = FeeMode::PER_LOT;

    // Futures only; every one off at 0.
    /// Of the mark times the size, when above the fixed amounts.
    std::int16_t initial_margin_bps = 0;
    /// Of what a liquidation closed, into the insurance fund.
    std::int16_t liquidation_fee_bps = 0;
    /// Book time in ns since the epoch; 0 for a perpetual.
    std::int64_t expiry_time = 0;

    [[nodiscard]] constexpr bool is_futures() const noexcept {
        return type == SymbolType::FUTURES_CONTRACT;
    }

    [[nodiscard]] constexpr bool is_spot() const noexcept {
        return type == SymbolType::CURRENCY_EXCHANGE_PAIR;
    }

    [[nodiscard]] constexpr bool expired_at(std::int64_t now) const noexcept {
        return expiry_time != 0 && now >= expiry_time;
    }

    /// A negative taker fee would credit a bid at placement; in bps no fee may pass a lot's value.
    [[nodiscard]] constexpr bool fees_are_consistent() const noexcept {
        if (fee_mode == FeeMode::BPS) {
            return taker_fee >= 0 && taker_fee <= 10'000 && maker_fee >= -10'000
                   && taker_fee >= maker_fee;
        }
        return fee_mode == FeeMode::PER_LOT && taker_fee >= 0 && taker_fee >= maker_fee;
    }

    [[nodiscard]] constexpr bool fees_in_bps() const noexcept { return fee_mode == FeeMode::BPS; }

    /// Rounded up: the venue never pays a fraction. Needs `price * quote_scale_k` to fit.
    [[nodiscard]] constexpr std::int64_t bps_of_lot(std::int64_t price,
                                                    std::int64_t bps) const noexcept {
        __extension__ typedef __int128 Wide;
        const Wide scaled = Wide{price} * quote_scale_k * bps;
        return static_cast<std::int64_t>(scaled >= 0 ? (scaled + 9'999) / 10'000 : scaled / 10'000);
    }

    [[nodiscard]] constexpr std::int64_t taker_fee_at(std::int64_t price) const noexcept {
        return fee_mode == FeeMode::BPS ? bps_of_lot(price, taker_fee) : taker_fee;
    }

    [[nodiscard]] constexpr std::int64_t maker_fee_at(std::int64_t price) const noexcept {
        return fee_mode == FeeMode::BPS ? bps_of_lot(price, maker_fee) : maker_fee;
    }

    /// Each lot's rounding adds under one unit in BPS; saturates, which `check_amounts` refuses.
    [[nodiscard]] constexpr std::int64_t budget_fee_hold(std::int64_t size,
                                                         std::int64_t budget) const noexcept {
        __extension__ typedef __int128 Wide;
        constexpr Wide kMost = std::numeric_limits<std::int64_t>::max();
        const Wide fee = fee_mode == FeeMode::BPS
                             ? (Wide{budget} * quote_scale_k * taker_fee + 9'999) / 10'000 + size
                             : Wide{size} * taker_fee;
        return static_cast<std::int64_t>(std::min(fee, kMost));
    }

    [[nodiscard]] constexpr std::int64_t fee_floor() const noexcept {
        if (fee_mode == FeeMode::BPS || quote_scale_k <= 0 || taker_fee <= 0) {
            return 1;
        }
        return (taker_fee + quote_scale_k - 1) / quote_scale_k;
    }

    [[nodiscard]] constexpr bool margins_are_consistent() const noexcept {
        return maintenance_margin_bps >= 0 && maintenance_margin_bps <= 10'000
               && initial_margin_bps >= 0 && initial_margin_bps <= 10'000
               && liquidation_fee_bps >= 0 && liquidation_fee_bps <= 10'000 && expiry_time >= 0;
    }

    [[nodiscard]] constexpr MarginPerLot margin_per_lot(std::int64_t mark) const noexcept {
        if (initial_margin_bps == 0 || mark <= 0) {
            return MarginPerLot{.buy = margin_buy, .sell = margin_sell};
        }
        __extension__ typedef __int128 Wide;
        constexpr Wide kMost = std::numeric_limits<std::int64_t>::max();
        const Wide share = (Wide{mark} * initial_margin_bps + 9'999) / 10'000;
        const auto at_least = [&](std::int64_t fixed) {
            return static_cast<std::int64_t>(std::min(std::max(share, Wide{fixed}), kMost));
        };
        return MarginPerLot{.buy = at_least(margin_buy), .sell = at_least(margin_sell)};
    }

    [[nodiscard]] constexpr std::int64_t maintenance_per_lot(PositionDirection direction,
                                                             std::int64_t mark = 0) const noexcept {
        __extension__ typedef __int128 Wide;
        const Wide initial = margin_per_lot(mark).on(direction);
        return static_cast<std::int64_t>((initial * maintenance_margin_bps + 9'999) / 10'000);
    }

    [[nodiscard]] constexpr std::int64_t liquidation_fee(std::int64_t notional) const noexcept {
        __extension__ typedef __int128 Wide;
        if (notional <= 0 || liquidation_fee_bps == 0) {
            return 0;
        }
        const Wide fee = (Wide{notional} * liquidation_fee_bps + 9'999) / 10'000;
        return static_cast<std::int64_t>(fee);
    }

    [[nodiscard]] constexpr bool rules_are_consistent() const noexcept {
        return max_order_size >= 0 && max_order_notional >= 0 && min_price >= 0 && max_price >= 0
               && band_bps >= 0 && band_bps <= 10'000 && max_orders >= 0 && price_tick >= 0
               && (min_price == 0 || max_price == 0 || min_price <= max_price) && group < 64;
    }

    [[nodiscard]] constexpr bool has_rules() const noexcept {
        if (rules_known != 0) {
            return rules_known == 2;
        }
        return any_rule();
    }

    [[nodiscard]] constexpr bool any_rule() const noexcept {
        return max_order_size != 0 || max_order_notional != 0 || min_price != 0 || max_price != 0
               || band_bps != 0 || max_orders != 0 || price_tick > 1;
    }

    [[nodiscard]] constexpr CoreSymbolSpecification registered() const noexcept {
        CoreSymbolSpecification out = *this;
        out.rules_known = any_rule() ? 2 : 1;
        return out;
    }

    /// Futures profit in price steps times lots is settled in quote units as is: one per step.
    [[nodiscard]] constexpr bool scales_are_consistent() const noexcept {
        return base_scale_k > 0 && quote_scale_k > 0 && margin_buy >= 0 && margin_sell >= 0
               && (!is_futures() || quote_scale_k == 1);
    }

    /// INT32_MIN is reserved as an empty table key.
    [[nodiscard]] constexpr bool is_consistent() const noexcept {
        return symbol_id != std::numeric_limits<std::int32_t>::min() && scales_are_consistent()
               && fees_are_consistent() && margins_are_consistent() && rules_are_consistent();
    }

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        const StateHash fields =
            hash_fields(symbol_id, type, base_currency, quote_currency, base_scale_k, quote_scale_k,
                        taker_fee, maker_fee, margin_buy, margin_sell);
        // Optional parts are folded in only when set, so a plain symbol keeps the plain hash.
        const StateHash with_margin =
            maintenance_margin_bps == 0
                ? fields
                : OrderedHash{}.add(fields).field(maintenance_margin_bps).finish();
        const StateHash with_group =
            group == 0 ? with_margin : OrderedHash{}.add(with_margin).field(group).finish();
        const StateHash with_fees = fee_mode == FeeMode::PER_LOT
                                        ? with_group
                                        : OrderedHash{}.add(with_group).field(fee_mode).finish();
        const StateHash with_futures =
            initial_margin_bps == 0 && liquidation_fee_bps == 0 && expiry_time == 0
                ? with_fees
                : OrderedHash{}
                      .add(with_fees)
                      .field(initial_margin_bps)
                      .field(liquidation_fee_bps)
                      .field(expiry_time)
                      .finish();
        if (!has_rules()) {
            return with_futures;
        }
        return OrderedHash{}
            .add(with_futures)
            .field(max_order_size)
            .field(max_order_notional)
            .field(min_price)
            .field(max_price)
            .field(band_bps)
            .field(max_orders)
            .field(price_tick)
            .finish();
    }

    /// `rules_known` is derived and not compared.
    [[nodiscard]] friend constexpr bool operator==(const CoreSymbolSpecification& a,
                                                   const CoreSymbolSpecification& b) noexcept {
        return a.base_scale_k == b.base_scale_k && a.quote_scale_k == b.quote_scale_k
               && a.taker_fee == b.taker_fee && a.maker_fee == b.maker_fee
               && a.margin_buy == b.margin_buy && a.margin_sell == b.margin_sell
               && a.symbol_id == b.symbol_id && a.base_currency == b.base_currency
               && a.quote_currency == b.quote_currency && a.type == b.type
               && a.maintenance_margin_bps == b.maintenance_margin_bps
               && a.max_order_size == b.max_order_size
               && a.max_order_notional == b.max_order_notional && a.min_price == b.min_price
               && a.max_price == b.max_price && a.band_bps == b.band_bps
               && a.max_orders == b.max_orders && a.price_tick == b.price_tick && a.group == b.group
               && a.initial_margin_bps == b.initial_margin_bps
               && a.liquidation_fee_bps == b.liquidation_fee_bps && a.expiry_time == b.expiry_time
               && a.fee_mode == b.fee_mode;
    }
};

static_assert(sizeof(CoreSymbolSpecification) == 128);
static_assert(alignof(CoreSymbolSpecification) == 64);
static_assert(offsetof(CoreSymbolSpecification, max_order_size) == 64);
static_assert(std::is_trivially_copyable_v<CoreSymbolSpecification>);

} // namespace oeme::core
