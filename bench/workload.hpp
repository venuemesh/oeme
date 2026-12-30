// SPDX-License-Identifier: Apache-2.0

#pragma once

// Each book is held at a fixed size: a growing book would make latency drift from the workload
// rather than from the core.

#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/book/order_book_naive.hpp"
#include <algorithm>
#include <cmath>
#include <memory>
#include <optional>
#include <cstdint>
#include <random>
#include <vector>

namespace oeme::bench {

using oeme::core::CoreSymbolSpecification;
using oeme::core::OrderAction;
using oeme::core::OrderCommand;
using oeme::core::OrderCommandType;
using oeme::core::OrderType;
using oeme::core::SymbolType;

/// Fixed so books lay out alike from run to run; the core's default, zero, draws a new key.
inline constexpr std::uint64_t kBenchIdHashKey = 1;

struct WorkloadConfig {
    std::int32_t symbol_id = 241;

    std::int32_t symbol_count = 1;
    std::int32_t base_currency = 11;
    std::int32_t quote_currency = 15;

    std::int64_t first_uid = 100;
    std::int64_t users = 1'000;

    std::size_t resting_orders = 1'000;
    std::int64_t price_levels = 750;
    std::int64_t base_price = 1'000;

    bool margin = false;

    /// Small enough that no account runs out.
    std::int64_t margin_per_lot = 100;

    bool nop = false;

    bool venue = false;
    std::uint64_t id_hash_key = kBenchIdHashKey;
    double venue_message_skew = 0.8;
    double venue_aggressive_share = 0.04;
    double venue_trade_decay = 0.3;
    std::size_t venue_hot_resting = 4'000;
    std::size_t venue_tail_resting = 150;
    double venue_resting_decay = 0.5;
    double venue_maker_accounts = 0.02;
    double venue_maker_placements = 0.75;
    double venue_place_share = 0.38;
    double venue_cancel_share = 0.31;
    double venue_inside_spread = 0.03;
    double venue_at_best = 0.35;
    double venue_distance_exponent = 1.6;
    std::int64_t venue_max_distance = 1'000;
    /// Far enough from zero that no price walk in a run reaches it.
    std::int64_t venue_start_price = 100'000;

    bool venue_hold_depth = true;
    std::int64_t venue_size_max = 4;
    std::int32_t venue_sweep_levels = 0;
    double venue_hot_share = 0.0;
    double venue_depth_scale = 1.0;
    double venue_own_stp_share = 0.0;
    std::int64_t funding_scale = 1;
};

[[nodiscard]] inline CoreSymbolSpecification symbol_at(const WorkloadConfig& config,
                                                       std::int32_t index) {
    if (config.margin) {
        // Scales of one keep position values small and far from overflow.
        return CoreSymbolSpecification{
            .base_scale_k = 1,
            .quote_scale_k = 1,
            .taker_fee = 2,
            .maker_fee = 1,
            .margin_buy = config.margin_per_lot,
            .margin_sell = config.margin_per_lot,
            .symbol_id = config.symbol_id + index,
            .base_currency = config.base_currency,
            .quote_currency = config.quote_currency,
            .type = SymbolType::FUTURES_CONTRACT,
        };
    }

    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = config.symbol_id + index,
        .base_currency = config.base_currency,
        .quote_currency = config.quote_currency,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

[[nodiscard]] inline CoreSymbolSpecification symbol_of(const WorkloadConfig& config) {
    return symbol_at(config, 0);
}

[[nodiscard]] inline std::vector<CoreSymbolSpecification> symbols_of(const WorkloadConfig& config) {
    std::vector<CoreSymbolSpecification> out;
    const std::int32_t count = std::max(config.symbol_count, 1);
    out.reserve(static_cast<std::size_t>(count));
    for (std::int32_t index = 0; index < count; ++index) {
        out.push_back(symbol_at(config, index));
    }
    return out;
}

[[nodiscard]] inline std::size_t venue_depth(const WorkloadConfig& config, std::size_t symbol) {
    const double rank = static_cast<double>(symbol + 1);
    const auto depth = static_cast<std::size_t>(static_cast<double>(config.venue_hot_resting)
                                                * std::pow(rank, -config.venue_resting_decay));
    const std::size_t held = std::max(config.venue_tail_resting, depth);
    // Exact at a scale of one: a depth is far below 2^53.
    return static_cast<std::size_t>(static_cast<double>(held) * config.venue_depth_scale);
}

/// Swaps pairs between the busiest and idlest shards, so every shard keeps its number of books.
[[nodiscard]] inline std::vector<OrderCommand> shard_moves(const WorkloadConfig& config,
                                                           std::int32_t shards) {
    std::vector<OrderCommand> moves;
    if (!config.venue || shards < 2) {
        return moves;
    }
    const auto count = static_cast<std::size_t>(std::max(config.symbol_count, 1));
    const auto width = static_cast<std::size_t>(shards);
    std::vector<double> weight(count);
    std::vector<std::size_t> owner(count);
    std::vector<std::int32_t> ids(count);
    std::vector<double> load(width, 0.0);
    for (std::size_t s = 0; s < count; ++s) {
        weight[s] = std::pow(static_cast<double>(s + 1), -config.venue_message_skew);
        ids[s] = symbol_at(config, static_cast<std::int32_t>(s)).symbol_id;
        owner[s] = static_cast<std::size_t>(ids[s] & (shards - 1));
        load[owner[s]] += weight[s];
    }
    const std::vector<std::size_t> start = owner;
    for (int round = 0; round < 1'000; ++round) {
        const auto busiest =
            static_cast<std::size_t>(std::ranges::max_element(load) - load.begin());
        const auto idlest = static_cast<std::size_t>(std::ranges::min_element(load) - load.begin());
        double best = load[busiest];
        std::size_t give = count;
        std::size_t take = count;
        for (std::size_t a = 0; a < count; ++a) {
            if (owner[a] != busiest) {
                continue;
            }
            for (std::size_t b = 0; b < count; ++b) {
                if (owner[b] != idlest) {
                    continue;
                }
                const double shift = weight[a] - weight[b];
                const double worst = std::max(load[busiest] - shift, load[idlest] + shift);
                if (worst < best - 1e-12) {
                    best = worst;
                    give = a;
                    take = b;
                }
            }
        }
        if (give == count) {
            break;
        }
        const double shift = weight[give] - weight[take];
        load[busiest] -= shift;
        load[idlest] += shift;
        owner[give] = idlest;
        owner[take] = busiest;
    }
    for (std::size_t s = 0; s < count; ++s) {
        if (owner[s] != start[s]) {
            OrderCommand move{};
            move.command = OrderCommandType::MOVE_SYMBOL;
            move.symbol = ids[s];
            move.size = static_cast<std::int64_t>(owner[s]);
            moves.push_back(move);
        }
    }
    return moves;
}

[[nodiscard]] inline oeme::core::ExchangeCoreConfig core_config_for(
    const WorkloadConfig& config,
    oeme::core::ExchangeCoreConfig out = {}) {
    if (config.margin) {
        out.risk.margin_trading_enabled = true;
        out.matching.margin_trading_enabled = true;
    }
    out.matching.order_id_hash_key = config.id_hash_key;
    if (config.venue) {
        // Twice the depth: a sparse index seldom probes past the line already fetched.
        const auto count = static_cast<std::size_t>(std::max(config.symbol_count, 1));
        for (std::size_t s = 0; s < count; ++s) {
            const std::size_t depth = venue_depth(config, s);
            out.matching.expected_resting_orders[symbol_at(config, static_cast<std::int32_t>(s))
                                                     .symbol_id] = 2 * depth;
        }
    }
    return out;
}

/// Funded so that no order is refused, since a refusal takes a much shorter path.
[[nodiscard]] inline std::vector<OrderCommand> accounts(const WorkloadConfig& config) {
    std::vector<OrderCommand> stream;
    stream.reserve(static_cast<std::size_t>(config.users) * 3);

    std::int64_t transaction = 1;
    for (std::int64_t uid = config.first_uid; uid < config.first_uid + config.users; ++uid) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        stream.push_back(add);

        for (const std::int32_t currency :
             config.margin ? std::vector{config.quote_currency}
                           : std::vector{config.base_currency, config.quote_currency}) {
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = currency;
            deposit.price = (currency == config.base_currency ? 20'000'000 : 4'000'000'000)
                            * config.funding_scale;
            deposit.order_id = transaction++;
            deposit.order_type = static_cast<OrderType>(
                oeme::core::to_code(oeme::core::BalanceAdjustmentType::ADJUSTMENT));
            stream.push_back(deposit);
        }
    }
    return stream;
}

/// Generated against a naive model book per symbol, so cancels and moves name orders that still
/// rest rather than filled ones the book would refuse.
[[nodiscard]] inline std::vector<OrderCommand> trading(const WorkloadConfig& config,
                                                       std::uint64_t seed,
                                                       std::size_t count,
                                                       std::int64_t first_id) {
    std::mt19937_64 rng{seed};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };

    const auto symbols = static_cast<std::size_t>(std::max(config.symbol_count, 1));

    oeme::core::MatcherEventPool model_pool{4'096};
    std::vector<std::unique_ptr<oeme::core::OrderBookNaive>> models;
    models.reserve(symbols);
    for (std::size_t s = 0; s < symbols; ++s) {
        models.push_back(std::make_unique<oeme::core::OrderBookNaive>(
            symbol_at(config, static_cast<std::int32_t>(s)), model_pool));
    }

    struct Live {
        std::int64_t id;
        std::int64_t uid;
        std::int64_t reserve;
        bool is_bid;
    };

    std::vector<std::vector<Live>> live(symbols);
    for (std::vector<Live>& one : live) {
        one.reserve(config.resting_orders * 2);
    }

    const auto pick_live = [&](std::size_t s) -> std::optional<std::size_t> {
        std::vector<Live>& mine = live[s];
        while (!mine.empty()) {
            const std::size_t index = pick(mine.size());
            if (models[s]->get_order_by_id(mine[index].id) != nullptr) {
                return index;
            }
            mine[index] = mine.back();
            mine.pop_back();
        }
        return std::nullopt;
    };

    std::vector<OrderCommand> stream;
    stream.reserve(count);
    std::int64_t next_id = first_id;

    for (std::size_t i = 0; i < count; ++i) {
        const std::size_t s = symbols == 1 ? std::size_t{0} : pick(symbols);

        OrderCommand cmd{};
        cmd.symbol = config.symbol_id + static_cast<std::int32_t>(s);

        const std::uint64_t roll = pick(100);
        const std::optional<std::size_t> target = roll < 4 ? std::nullopt : pick_live(s);
        const bool refill = !target.has_value() || live[s].size() < config.resting_orders;

        if (refill || roll < 4) {
            cmd.uid = config.first_uid
                      + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(config.users)));
            const auto action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            const std::int64_t price =
                config.base_price
                + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(config.price_levels)));
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.action = action;
            // At or above the target only IOC orders are placed, so the book cannot grow past it.
            cmd.order_type = refill ? OrderType::GTC : OrderType::IOC;
            cmd.price = price;
            cmd.size = 1 + static_cast<std::int64_t>(pick(4));
            cmd.reserve_bid_price =
                action == OrderAction::BID ? price + static_cast<std::int64_t>(pick(200)) : 0;
            cmd.order_id = next_id++;
        } else if (roll < 12) {
            cmd.command = OrderCommandType::CANCEL_ORDER;
            cmd.order_id = live[s][*target].id;
            cmd.uid = live[s][*target].uid;
            live[s][*target] = live[s].back();
            live[s].pop_back();
        } else {
            cmd.command = OrderCommandType::MOVE_ORDER;
            cmd.order_id = live[s][*target].id;
            cmd.uid = live[s][*target].uid;

            // A bid may not move above what it reserved.
            const std::int64_t top =
                config.base_price + static_cast<std::int64_t>(config.price_levels);
            const std::int64_t ceiling =
                live[s][*target].is_bid ? std::min(live[s][*target].reserve, top) : top;
            const auto span = static_cast<std::uint64_t>(ceiling - config.base_price + 1);
            cmd.price = config.base_price + static_cast<std::int64_t>(pick(span));
        }

        // The model book needs the risk verdict; the sent command's code is the pipeline's.
        OrderCommand applied = cmd;
        if (applied.command == OrderCommandType::PLACE_ORDER) {
            applied.result_code = oeme::core::CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        models[s]->process(applied);
        model_pool.release_chain(applied.matcher_event);

        if (cmd.command == OrderCommandType::PLACE_ORDER && cmd.order_type == OrderType::GTC
            && models[s]->get_order_by_id(cmd.order_id) != nullptr) {
            live[s].push_back(Live{.id = cmd.order_id,
                                   .uid = cmd.uid,
                                   .reserve = cmd.reserve_bid_price,
                                   .is_bid = cmd.action == OrderAction::BID});
        }

        stream.push_back(cmd);
    }
    return stream;
}

/// All but `refused` and `fill` count only after the opening placements.
struct VenueStats {
    std::vector<std::uint64_t> messages;
    std::vector<std::uint64_t> trades;
    std::uint64_t total = 0;
    std::uint64_t maker_messages = 0;
    std::uint64_t refused = 0;
    std::uint64_t fill = 0;
    std::uint64_t passive = 0;
    std::uint64_t at_best = 0;
    std::uint64_t behind = 0;
    std::uint64_t behind_ticks = 0;
    std::uint64_t executions = 0;
    std::uint64_t events = 0;
    std::uint64_t places = 0;
    std::uint64_t iocs = 0;
    std::uint64_t cancels = 0;
    std::uint64_t moves = 0;
    std::uint64_t own_stp = 0;
};

/// Unlike `trading`, keeps its model books between calls: later calls continue the same market.
class VenueStream {
public:
    VenueStream(const WorkloadConfig& config, std::uint64_t seed, std::int64_t first_id)
        : config_{config},
          rng_{seed},
          next_id_{first_id},
          symbols_{static_cast<std::size_t>(std::max(config.symbol_count, 1))},
          model_pool_{4'096} {
        double total = 0.0;
        for (std::size_t s = 0; s < symbols_; ++s) {
            const double rank = static_cast<double>(s + 1);
            total += std::pow(rank, -config.venue_message_skew);
            cumulative_.push_back(total);
            aggressive_.push_back(config.venue_aggressive_share
                                  * std::pow(rank, -config.venue_trade_decay));
            target_.push_back(venue_depth(config, s));

            models_.push_back(std::make_unique<oeme::core::OrderBookNaive>(
                symbol_at(config, static_cast<std::int32_t>(s)), model_pool_));
            live_.emplace_back();
            mid_.push_back(config.venue_start_price);
        }

        double weight = 0.0;
        for (std::int64_t d = 1; d <= config.venue_max_distance; ++d) {
            weight += std::pow(static_cast<double>(d), -config.venue_distance_exponent);
            distance_cdf_.push_back(weight);
        }

        makers_ =
            std::max<std::int64_t>(1, static_cast<std::int64_t>(static_cast<double>(config.users)
                                                                * config.venue_maker_accounts));
        stats_.messages.assign(symbols_, 0);
        stats_.trades.assign(symbols_, 0);
    }

    [[nodiscard]] std::vector<OrderCommand> next(std::size_t count) {
        std::vector<OrderCommand> out;
        out.reserve(count);
        filling_ = true;
        while (out.size() < count && fill_symbol_ < symbols_) {
            if (live_[fill_symbol_].size() >= target_[fill_symbol_]) {
                ++fill_symbol_;
                continue;
            }
            const auto side = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            out.push_back(place(fill_symbol_, side, maker(), OrderType::GTC));
        }
        filling_ = false;
        while (out.size() < count) {
            out.push_back(one());
        }
        return out;
    }

    [[nodiscard]] const VenueStats& stats() const noexcept { return stats_; }

    [[nodiscard]] std::size_t resting() const {
        std::size_t total = 0;
        for (const auto& model : models_) {
            total += model->ask_orders().size() + model->bid_orders().size();
        }
        return total;
    }

    [[nodiscard]] std::size_t target(std::size_t symbol) const { return target_[symbol]; }

private:
    struct Live {
        std::int64_t id;
        std::int64_t uid;
        std::int64_t reserve;
        bool is_bid;
    };

    struct Best {
        std::optional<std::int64_t> ask;
        std::optional<std::int64_t> bid;
    };

    [[nodiscard]] std::uint64_t pick(std::uint64_t n) { return rng_() % n; }

    [[nodiscard]] double uniform() { return static_cast<double>(rng_() >> 11U) * 0x1.0p-53; }

    [[nodiscard]] bool chance(double p) { return uniform() < p; }

    [[nodiscard]] std::int64_t lots() {
        return 1
               + static_cast<std::int64_t>(pick(
                   static_cast<std::uint64_t>(std::max<std::int64_t>(config_.venue_size_max, 1))));
    }

    [[nodiscard]] std::int64_t maker() {
        return config_.first_uid
               + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(makers_)));
    }

    [[nodiscard]] std::int64_t taker() {
        const std::int64_t takers = config_.users - makers_;
        if (takers <= 0) {
            return maker();
        }
        return config_.first_uid + makers_
               + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(takers)));
    }

    [[nodiscard]] std::size_t pick_symbol() {
        if (config_.venue_hot_share > 0.0 && chance(config_.venue_hot_share)) {
            return 0;
        }
        const double u = uniform() * cumulative_.back();
        const auto it = std::upper_bound(cumulative_.begin(), cumulative_.end(), u);
        return std::min(static_cast<std::size_t>(it - cumulative_.begin()), symbols_ - 1);
    }

    [[nodiscard]] std::int64_t distance() {
        const double u = uniform() * distance_cdf_.back();
        const auto it = std::upper_bound(distance_cdf_.begin(), distance_cdf_.end(), u);
        return 1 + (it - distance_cdf_.begin());
    }

    [[nodiscard]] Best best(std::size_t s) const {
        oeme::core::L2MarketData l2;
        models_[s]->fill_l2(1, l2);
        Best out;
        if (!l2.asks().empty()) {
            out.ask = l2.asks().front().price;
        }
        if (!l2.bids().empty()) {
            out.bid = l2.bids().front().price;
        }
        return out;
    }

    [[nodiscard]] std::int64_t passive_price(std::size_t s, OrderAction side) {
        const Best now = best(s);
        if (now.ask.has_value() && now.bid.has_value()) {
            mid_[s] = (*now.ask + *now.bid) / 2;
        }
        const bool ask = side == OrderAction::ASK;
        std::int64_t ref = 0;
        if (ask) {
            ref =
                now.ask.has_value() ? *now.ask : (now.bid.has_value() ? *now.bid + 1 : mid_[s] + 1);
        } else {
            ref =
                now.bid.has_value() ? *now.bid : (now.ask.has_value() ? *now.ask - 1 : mid_[s] - 1);
        }

        if (!filling_) {
            ++stats_.passive;
        }
        const double u = uniform();
        if (u < config_.venue_inside_spread && now.ask.has_value() && now.bid.has_value()
            && *now.ask - *now.bid > 1) {
            return *now.bid + 1
                   + static_cast<std::int64_t>(
                       pick(static_cast<std::uint64_t>(*now.ask - *now.bid - 1)));
        }
        if (u < config_.venue_inside_spread + config_.venue_at_best) {
            if (!filling_) {
                ++stats_.at_best;
            }
            return std::max<std::int64_t>(ref, 1);
        }
        const std::int64_t ticks = distance();
        if (!filling_) {
            ++stats_.behind;
            stats_.behind_ticks += static_cast<std::uint64_t>(ticks);
        }
        return ask ? ref + ticks : std::max<std::int64_t>(ref - ticks, 1);
    }

    [[nodiscard]] OrderCommand place(std::size_t s,
                                     OrderAction side,
                                     std::int64_t uid,
                                     OrderType type) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.symbol = config_.symbol_id + static_cast<std::int32_t>(s);
        cmd.uid = uid;
        cmd.action = side;
        cmd.order_type = type;
        cmd.price = passive_price(s, side);
        cmd.size = lots();
        // A bid reserves enough to be moved anywhere a move can send it.
        cmd.reserve_bid_price =
            side == OrderAction::BID ? cmd.price + config_.venue_max_distance : 0;
        cmd.order_id = next_id_++;
        return apply(s, cmd);
    }

    [[nodiscard]] std::optional<OrderCommand> aggressive(std::size_t s) {
        const Best now = best(s);
        const bool buy = pick(2) == 0;
        if ((buy && !now.ask.has_value()) || (!buy && !now.bid.has_value())) {
            return std::nullopt;
        }
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.symbol = config_.symbol_id + static_cast<std::int32_t>(s);
        cmd.uid = chance(0.9) ? taker() : maker();
        cmd.action = buy ? OrderAction::BID : OrderAction::ASK;
        cmd.order_type = OrderType::IOC;
        if (config_.venue_sweep_levels > 0) {
            oeme::core::L2MarketData l2;
            models_[s]->fill_l2(config_.venue_sweep_levels, l2);
            const auto& levels = buy ? l2.asks() : l2.bids();
            std::int64_t total = 0;
            for (const auto& level : levels) {
                total += level.volume;
            }
            cmd.price = levels.back().price;
            cmd.size = std::max<std::int64_t>(total, 1);
            cmd.reserve_bid_price = buy ? cmd.price : 0;
            cmd.order_id = next_id_++;
            return apply(s, cmd);
        }
        const auto through = static_cast<std::int64_t>(pick(3));
        cmd.price = buy ? *now.ask + through : std::max<std::int64_t>(*now.bid - through, 1);
        cmd.size = lots();
        cmd.reserve_bid_price = buy ? cmd.price : 0;
        cmd.order_id = next_id_++;
        return apply(s, cmd);
    }

    [[nodiscard]] std::optional<std::size_t> pick_live(std::size_t s) {
        std::vector<Live>& mine = live_[s];
        while (!mine.empty()) {
            const std::size_t index = pick(mine.size());
            if (models_[s]->get_order_by_id(mine[index].id) != nullptr) {
                return index;
            }
            mine[index] = mine.back();
            mine.pop_back();
        }
        return std::nullopt;
    }

    [[nodiscard]] OrderCommand one() {
        const std::size_t s = pick_symbol();
        if (chance(aggressive_[s])) {
            if (std::optional<OrderCommand> taken = aggressive(s); taken.has_value()) {
                return *taken;
            }
        }

        enum class Kind { Place, Cancel, Move };
        const double u = uniform();
        Kind kind = u < config_.venue_place_share                                ? Kind::Place
                    : u < config_.venue_place_share + config_.venue_cancel_share ? Kind::Cancel
                                                                                 : Kind::Move;
        const auto depth = static_cast<double>(live_[s].size());
        const auto wanted = static_cast<double>(target_[s]);
        if (depth < wanted * 0.95) {
            kind = Kind::Place;
        } else if (config_.venue_hold_depth && depth > wanted * 1.05 && kind == Kind::Place) {
            kind = Kind::Cancel;
        }

        std::optional<std::size_t> target;
        if (kind != Kind::Place) {
            target = pick_live(s);
            if (!target.has_value()) {
                kind = Kind::Place;
            }
        }

        if (kind == Kind::Place) {
            const auto side = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            return place(s, side, chance(config_.venue_maker_placements) ? maker() : taker(),
                         OrderType::GTC);
        }

        const Live order = live_[s][*target];
        OrderCommand cmd{};
        cmd.symbol = config_.symbol_id + static_cast<std::int32_t>(s);
        cmd.order_id = order.id;
        cmd.uid = order.uid;
        if (kind == Kind::Cancel) {
            cmd.command = OrderCommandType::CANCEL_ORDER;
            live_[s][*target] = live_[s].back();
            live_[s].pop_back();
        } else {
            cmd.command = OrderCommandType::MOVE_ORDER;
            const std::int64_t price =
                passive_price(s, order.is_bid ? OrderAction::BID : OrderAction::ASK);
            cmd.price = order.is_bid ? std::min(price, order.reserve) : price;
        }
        return apply(s, cmd);
    }

    [[nodiscard]] OrderCommand apply(std::size_t s, const OrderCommand& sent) {
        OrderCommand cmd = sent;
        if (cmd.command == OrderCommandType::PLACE_ORDER && config_.venue_own_stp_share > 0.0
            && chance(config_.venue_own_stp_share)) {
            // CANCEL_RESTING, CANCEL_INCOMING or CANCEL_BOTH.
            cmd.stp = static_cast<oeme::core::SelfTradePrevention>(2 + pick(3));
        }
        OrderCommand applied = cmd;
        if (applied.command == OrderCommandType::PLACE_ORDER) {
            applied.result_code = oeme::core::CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        const oeme::core::CommandResultCode code = models_[s]->process(applied);
        bool traded = false;
        std::uint64_t trades = 0;
        std::uint64_t events = 0;
        for (oeme::core::EventRef ref = applied.matcher_event; ref != oeme::core::kNoEvent;
             ref = model_pool_[ref].next) {
            ++events;
            if (model_pool_[ref].event_type == oeme::core::MatcherEventType::TRADE) {
                traded = true;
                ++trades;
            }
        }
        model_pool_.release_chain(applied.matcher_event);

        if (code != oeme::core::CommandResultCode::SUCCESS) {
            ++stats_.refused;
        }
        if (filling_) {
            ++stats_.fill;
        } else {
            ++stats_.messages[s];
            ++stats_.total;
            stats_.executions += trades;
            stats_.events += events;
            if (cmd.command == OrderCommandType::PLACE_ORDER) {
                ++stats_.places;
                stats_.iocs += cmd.order_type == OrderType::GTC ? 0U : 1U;
                stats_.own_stp += cmd.stp == oeme::core::SelfTradePrevention::VENUE ? 0U : 1U;
            } else if (cmd.command == OrderCommandType::CANCEL_ORDER) {
                ++stats_.cancels;
            } else {
                ++stats_.moves;
            }
            if (traded) {
                ++stats_.trades[s];
            }
            if (cmd.uid < config_.first_uid + makers_) {
                ++stats_.maker_messages;
            }
        }

        if (cmd.command == OrderCommandType::PLACE_ORDER && cmd.order_type == OrderType::GTC
            && models_[s]->get_order_by_id(cmd.order_id) != nullptr) {
            live_[s].push_back(Live{.id = cmd.order_id,
                                    .uid = cmd.uid,
                                    .reserve = cmd.reserve_bid_price,
                                    .is_bid = cmd.action == OrderAction::BID});
        }
        return cmd;
    }

    WorkloadConfig config_;
    std::mt19937_64 rng_;
    std::int64_t next_id_;
    std::size_t symbols_;
    std::int64_t makers_ = 1;

    oeme::core::MatcherEventPool model_pool_;
    std::vector<std::unique_ptr<oeme::core::OrderBookNaive>> models_;
    std::vector<std::vector<Live>> live_;
    std::vector<std::int64_t> mid_;

    std::vector<double> cumulative_;
    std::vector<double> aggressive_;
    std::vector<std::size_t> target_;
    std::vector<double> distance_cdf_;

    std::size_t fill_symbol_ = 0;
    bool filling_ = false;
    VenueStats stats_;
};

class StreamSource {
public:
    explicit StreamSource(const WorkloadConfig& config) : config_{config} {}

    [[nodiscard]] std::vector<OrderCommand> take(std::uint64_t seed,
                                                 std::size_t count,
                                                 std::int64_t first_id) {
        if (config_.nop) {
            OrderCommand nop{};
            nop.command = OrderCommandType::NOP;
            return std::vector<OrderCommand>(count, nop);
        }
        if (!config_.venue) {
            return trading(config_, seed, count, first_id);
        }
        if (venue_ == nullptr) {
            venue_ = std::make_unique<VenueStream>(config_, seed, first_id);
        }
        return venue_->next(count);
    }

    [[nodiscard]] const VenueStream* venue() const noexcept { return venue_.get(); }

private:
    WorkloadConfig config_;
    std::unique_ptr<VenueStream> venue_;
};

} // namespace oeme::bench
