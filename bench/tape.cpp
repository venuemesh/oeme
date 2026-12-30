// SPDX-License-Identifier: Apache-2.0
#include "tape.hpp"

#include "oeme/core/common/compression.hpp"
#include "oeme/core/persistence/journal.hpp"

#include <algorithm>
#include <barrier>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <limits>
#include <mutex>
#include <ostream>
#include <stdexcept>

#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

namespace oeme::bench::tape {

using core::CommandResultCode;
using core::OrderAction;
using core::OrderCommandType;
using core::OrderType;

namespace {

// splitmix64's finaliser.
[[nodiscard]] constexpr std::uint64_t mix(std::uint64_t x) noexcept {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27U)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31U);
}

[[nodiscard]] std::uint64_t stream_seed(std::uint64_t seed,
                                        std::uint64_t salt,
                                        std::uint64_t index) noexcept {
    return mix(seed ^ mix(salt ^ mix(index)));
}

struct Fnv {
    std::uint64_t hash = 0xcbf29ce484222325ULL;
    void bits(std::uint64_t value) {
        for (int i = 0; i < 8; ++i) {
            hash ^= value & 0xffU;
            hash *= 0x100000001b3ULL;
            value >>= 8U;
        }
    }
    template <typename T>
    void add(T value) {
        if constexpr (std::is_floating_point_v<T>) {
            bits(std::bit_cast<std::uint64_t>(static_cast<double>(value)));
        } else {
            bits(static_cast<std::uint64_t>(value));
        }
    }
};

void spin_pause() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    _mm_pause();
#endif
}

[[nodiscard]] OrderCommand placement_of(const StandingOrder& order, std::int32_t symbol_id) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.symbol = symbol_id;
    cmd.uid = order.uid;
    cmd.order_id = order.id;
    cmd.action = order.action;
    cmd.order_type = OrderType::GTC;
    cmd.price = order.price;
    cmd.size = order.size;
    cmd.reserve_bid_price = order.reserve;
    return cmd;
}

[[nodiscard]] std::int64_t makers_of(const WorkloadConfig& w) {
    return std::max<std::int64_t>(
        1, static_cast<std::int64_t>(static_cast<double>(w.users) * w.venue_maker_accounts));
}

[[nodiscard]] std::size_t symbols_of_spec(const TapeSpec& spec) {
    return static_cast<std::size_t>(std::max(spec.workload.symbol_count, 1));
}

} // namespace

std::string refusal(const TapeSpec& spec) {
    const WorkloadConfig& w = spec.workload;
    if (!w.venue) {
        return "a tape is a venue's stream: workload.venue";
    }
    if (w.margin) {
        return "a tape trades spot pairs: margin positions would grow lap after lap";
    }
    if (w.venue_own_stp_share > 0.0) {
        return "a tape's placements carry no self-trade prevention of their own: one could take a "
               "standing "
               "order out of its book without a trade (workload.own_stp)";
    }
    if (spec.commands < 1) {
        return "a tape needs a lap of at least one command (tape.commands)";
    }
    if (!(spec.standing_share > 0.0 && spec.standing_share <= 1.0)) {
        return "the standing books' share of the depth is above 0 and at most 1 (tape.standing)";
    }
    if (w.venue_start_price
        <= static_cast<std::int64_t>(venue_depth(w, 0)) + w.venue_max_distance) {
        return "the start price leaves no room for the standing bids";
    }
    return {};
}

std::uint64_t spec_hash(const TapeSpec& spec) {
    const WorkloadConfig& w = spec.workload;
    Fnv f;
    f.add(kGeneratorVersion);
    f.add(spec.seed);
    f.add(spec.commands);
    f.add(spec.standing_share);
    f.add(w.symbol_id);
    f.add(w.symbol_count);
    f.add(w.base_currency);
    f.add(w.quote_currency);
    f.add(w.first_uid);
    f.add(w.users);
    f.add(w.venue_message_skew);
    f.add(w.venue_aggressive_share);
    f.add(w.venue_trade_decay);
    f.add(w.venue_hot_resting);
    f.add(w.venue_tail_resting);
    f.add(w.venue_resting_decay);
    f.add(w.venue_maker_accounts);
    f.add(w.venue_maker_placements);
    f.add(w.venue_place_share);
    f.add(w.venue_cancel_share);
    f.add(w.venue_inside_spread);
    f.add(w.venue_at_best);
    f.add(w.venue_distance_exponent);
    f.add(w.venue_max_distance);
    f.add(w.venue_start_price);
    f.add(w.venue_hold_depth);
    f.add(w.venue_size_max);
    f.add(w.venue_sweep_levels);
    f.add(w.venue_hot_share);
    f.add(w.venue_depth_scale);
    return f.hash;
}

std::string file_name(const TapeSpec& spec) {
    char hex[17];
    std::snprintf(hex, sizeof hex, "%016llx", static_cast<unsigned long long>(spec_hash(spec)));
    return std::string{"tape-"} + hex + ".tape";
}

std::int64_t restore_step(const WorkloadConfig& workload) {
    return 1
           + std::max<std::int64_t>(std::max<std::int64_t>(workload.venue_size_max, 1),
                                    workload.venue_sweep_levels);
}

StandingBooks::StandingBooks(const TapeSpec& spec) {
    const WorkloadConfig& w = spec.workload;
    const std::size_t symbols = symbols_of_spec(spec);
    const std::int64_t makers = makers_of(w);
    const auto size_span =
        static_cast<std::uint64_t>(2 * std::max<std::int64_t>(w.venue_size_max, 1));
    std::int64_t id = 1;
    first_.push_back(0);
    for (std::size_t s = 0; s < symbols; ++s) {
        std::mt19937_64 rng{stream_seed(spec.seed, 0x57A4D, s)};
        const std::int64_t levels = std::max<std::int64_t>(
            1, std::llround(spec.standing_share * static_cast<double>(venue_depth(w, s)) / 2.0));
        for (std::int64_t j = 0; j < levels; ++j) {
            for (const OrderAction side : {OrderAction::ASK, OrderAction::BID}) {
                StandingOrder order;
                order.id = id++;
                order.uid = w.first_uid
                            + static_cast<std::int64_t>(rng() % static_cast<std::uint64_t>(makers));
                order.action = side;
                order.price = side == OrderAction::ASK ? w.venue_start_price + 1 + j
                                                       : w.venue_start_price - 1 - j;
                order.size = 1 + static_cast<std::int64_t>(rng() % size_span);
                order.reserve = side == OrderAction::BID ? order.price + w.venue_max_distance : 0;
                orders_.push_back(order);
            }
        }
        first_.push_back(orders_.size());
    }
}

std::span<const StandingOrder> StandingBooks::of(std::size_t symbol) const {
    return std::span<const StandingOrder>{orders_}.subspan(first_[symbol],
                                                           first_[symbol + 1] - first_[symbol]);
}

std::int64_t StandingBooks::levels(std::size_t symbol) const {
    return static_cast<std::int64_t>((first_[symbol + 1] - first_[symbol]) / 2);
}

std::vector<OrderCommand> StandingBooks::placements(const TapeSpec& spec) const {
    std::vector<OrderCommand> out;
    out.reserve(orders_.size());
    for (std::size_t s = 0; s + 1 < first_.size(); ++s) {
        for (const StandingOrder& order : of(s)) {
            out.push_back(
                placement_of(order, spec.workload.symbol_id + static_cast<std::int32_t>(s)));
        }
    }
    return out;
}

Schedule::Schedule(const TapeSpec& spec) : seed_{spec.seed} {
    const WorkloadConfig& w = spec.workload;
    const std::size_t n = symbols_of_spec(spec);
    share_.resize(n);
    double total = 0.0;
    for (std::size_t s = 0; s < n; ++s) {
        share_[s] = std::pow(static_cast<double>(s + 1), -w.venue_message_skew);
        total += share_[s];
    }
    const double hot = std::clamp(w.venue_hot_share, 0.0, 1.0);
    for (std::size_t s = 0; s < n; ++s) {
        share_[s] = (1.0 - hot) * share_[s] / total + (s == 0 ? hot : 0.0);
    }

    // Vose's alias method: a column holds its symbol below the threshold, its alias above.
    threshold_.assign(n, std::uint64_t{1} << 32U);
    alias_.resize(n);
    std::vector<double> scaled(n);
    std::vector<std::uint32_t> small;
    std::vector<std::uint32_t> large;
    for (std::size_t s = 0; s < n; ++s) {
        scaled[s] = share_[s] * static_cast<double>(n);
        alias_[s] = static_cast<std::uint32_t>(s);
        (scaled[s] < 1.0 ? small : large).push_back(static_cast<std::uint32_t>(s));
    }
    while (!small.empty() && !large.empty()) {
        const std::uint32_t low = small.back();
        small.pop_back();
        const std::uint32_t high = large.back();
        threshold_[low] = static_cast<std::uint64_t>(scaled[low] * 4294967296.0);
        alias_[low] = high;
        scaled[high] -= 1.0 - scaled[low];
        if (scaled[high] < 1.0) {
            large.pop_back();
            small.push_back(high);
        }
    }
}

Schedule::Schedule(std::uint64_t seed,
                   std::vector<std::uint64_t> threshold,
                   std::vector<std::uint32_t> alias)
    : seed_{seed}, threshold_{std::move(threshold)}, alias_{std::move(alias)} {}

void Schedule::draw(std::int64_t from, std::span<std::uint32_t> out) const {
    const std::uint64_t n = alias_.size();
    std::size_t at = 0;
    while (at < out.size()) {
        const std::int64_t position = from + static_cast<std::int64_t>(at);
        const auto block = static_cast<std::uint64_t>(position / kBlock);
        const auto into = static_cast<std::uint64_t>(position % kBlock);
        // A block's stream steps by a constant: its k-th state is reached in one step.
        std::uint64_t state = stream_seed(seed_, 0x5CED, block) + into * 0x9e3779b97f4a7c15ULL;
        const std::size_t count = std::min<std::size_t>(
            static_cast<std::size_t>(kBlock - static_cast<std::int64_t>(into)), out.size() - at);
        for (std::size_t k = 0; k < count; ++k) {
            state += 0x9e3779b97f4a7c15ULL;
            std::uint64_t z = state;
            z = (z ^ (z >> 30U)) * 0xbf58476d1ce4e5b9ULL;
            z = (z ^ (z >> 27U)) * 0x94d049bb133111ebULL;
            z ^= z >> 31U;
            const auto column = static_cast<std::uint32_t>(((z >> 32U) * n) >> 32U);
            out[at + k] = (z & 0xffff'ffffULL) < threshold_[column] ? column : alias_[column];
        }
        at += count;
    }
}

Layout make_layout(const TapeSpec& spec, const Schedule& schedule, unsigned threads) {
    const std::size_t n = schedule.symbols();
    const std::int64_t lap = spec.commands;
    Layout layout;
    layout.slots.assign(n, 0);
    layout.tail.assign(n, 0);
    layout.start.resize(n);
    for (std::size_t s = 0; s < n; ++s) {
        const double u = static_cast<double>(stream_seed(spec.seed, 0x57A87, s) >> 11U) * 0x1.0p-53;
        layout.start[s] = std::min<std::int64_t>(
            lap - 1, static_cast<std::int64_t>(u * static_cast<double>(lap)));
    }
    threads = std::max(1U, threads);
    const std::int64_t blocks = (lap + Schedule::kBlock - 1) / Schedule::kBlock;
    std::vector<Layout> parts(threads);
    {
        std::vector<std::jthread> workers;
        for (unsigned t = 0; t < threads; ++t) {
            workers.emplace_back([&, t] {
                Layout& part = parts[t];
                part.slots.assign(n, 0);
                part.tail.assign(n, 0);
                std::vector<std::uint32_t> symbols(static_cast<std::size_t>(Schedule::kBlock));
                for (std::int64_t b = t; b < blocks; b += threads) {
                    const std::int64_t from = b * Schedule::kBlock;
                    const auto count =
                        static_cast<std::size_t>(std::min(Schedule::kBlock, lap - from));
                    schedule.draw(from, std::span{symbols}.first(count));
                    for (std::size_t k = 0; k < count; ++k) {
                        const std::uint32_t s = symbols[k];
                        ++part.slots[s];
                        part.tail[s] +=
                            from + static_cast<std::int64_t>(k) < layout.start[s] ? 1 : 0;
                    }
                }
            });
        }
    }
    for (const Layout& part : parts) {
        for (std::size_t s = 0; s < n; ++s) {
            layout.slots[s] += part.slots[s];
            layout.tail[s] += part.tail[s];
        }
    }
    return layout;
}

CycleGenerator::CycleGenerator(const TapeSpec& spec,
                               std::size_t symbol,
                               std::int64_t length,
                               std::span<const StandingOrder> standing)
    : spec_{&spec},
      config_{spec.workload},
      symbol_id_{spec.workload.symbol_id + static_cast<std::int32_t>(symbol)},
      length_{length},
      standing_{standing},
      rng_{stream_seed(spec.seed, 0xC1C1E, symbol)},
      pool_{4'096},
      book_{symbol_at(spec.workload, static_cast<std::int32_t>(symbol)), pool_,
            2 * venue_depth(spec.workload, symbol) + 64, kBenchIdHashKey} {
    // The core's defaults, which a tape's run is held to.
    book_.set_self_trade_prevention(core::SelfTradePrevention::OFF);
    book_.set_size_increase(core::SizeIncreasePolicy::LOSE_PRIORITY);
    first_standing_ = standing_.empty() ? 0 : standing_.front().id;
    touched_.assign(standing_.size(), 0);
    makers_ = makers_of(config_);
    const double rank = static_cast<double>(symbol + 1);
    aggressive_share_ = config_.venue_aggressive_share * std::pow(rank, -config_.venue_trade_decay);
    target_ = venue_depth(config_, symbol);
    reversion_ticks_ = std::max<std::int64_t>(8, static_cast<std::int64_t>(standing_.size() / 8));
    step_ = restore_step(config_);
    double weight = 0.0;
    for (std::int64_t d = 1; d <= config_.venue_max_distance; ++d) {
        weight += std::pow(static_cast<double>(d), -config_.venue_distance_exponent);
        distance_cdf_.push_back(weight);
    }
    start_mid_ = config_.venue_start_price;
    mid_ = start_mid_;
    for (const StandingOrder& order : standing_) {
        OrderCommand cmd = placement_of(order, symbol_id_);
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        static_cast<void>(book_.process(cmd));
        pool_.release_chain(cmd.matcher_event);
    }
}

std::int64_t CycleGenerator::lots() {
    return 1
           + static_cast<std::int64_t>(
               pick(static_cast<std::uint64_t>(std::max<std::int64_t>(config_.venue_size_max, 1))));
}

std::int64_t CycleGenerator::maker() {
    return config_.first_uid + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(makers_)));
}

std::int64_t CycleGenerator::taker() {
    const std::int64_t takers = config_.users - makers_;
    if (takers <= 0) {
        return maker();
    }
    return config_.first_uid + makers_
           + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(takers)));
}

std::int64_t CycleGenerator::distance() {
    const double u = uniform() * distance_cdf_.back();
    const auto it = std::upper_bound(distance_cdf_.begin(), distance_cdf_.end(), u);
    return 1 + (it - distance_cdf_.begin());
}

CycleGenerator::Best CycleGenerator::best() {
    book_.fill_l2(1, l2_);
    Best out;
    if (!l2_.asks().empty()) {
        out.ask = l2_.asks().front().price;
    }
    if (!l2_.bids().empty()) {
        out.bid = l2_.bids().front().price;
    }
    if (out.ask.has_value() && out.bid.has_value()) {
        mid_ = (*out.ask + *out.bid) / 2;
    }
    return out;
}

std::int64_t CycleGenerator::passive_price(OrderAction side, const Best& now) {
    const bool ask = side == OrderAction::ASK;
    std::int64_t ref = 0;
    if (ask) {
        ref = now.ask.has_value() ? *now.ask : (now.bid.has_value() ? *now.bid + 1 : mid_ + 1);
    } else {
        ref = now.bid.has_value() ? *now.bid : (now.ask.has_value() ? *now.ask - 1 : mid_ - 1);
    }
    const double u = uniform();
    if (u < config_.venue_inside_spread && now.ask.has_value() && now.bid.has_value()
        && *now.ask - *now.bid > 1) {
        return *now.bid + 1
               + static_cast<std::int64_t>(
                   pick(static_cast<std::uint64_t>(*now.ask - *now.bid - 1)));
    }
    if (u < config_.venue_inside_spread + config_.venue_at_best) {
        return std::max<std::int64_t>(ref, 1);
    }
    const std::int64_t ticks = distance();
    return ask ? ref + ticks : std::max<std::int64_t>(ref - ticks, 1);
}

std::optional<std::size_t> CycleGenerator::pick_live() {
    while (!live_.empty()) {
        const std::size_t index = pick(live_.size());
        if (book_.find_order(live_[index].id).has_value()) {
            return index;
        }
        live_[index] = live_.back();
        live_.pop_back();
    }
    return std::nullopt;
}

std::int64_t CycleGenerator::restore_needs() const noexcept {
    const auto standing_resting = static_cast<std::int64_t>(standing_.size()) - filled_count_;
    const std::int64_t own = static_cast<std::int64_t>(book_.order_count()) - standing_resting;
    return own + touched_count_;
}

OrderCommand CycleGenerator::next(std::int64_t position, bool tail) {
    if (done_ >= length_) {
        throw std::logic_error("tape: a cycle asked for a command past its end");
    }
    const std::int64_t lap = spec_->commands;
    // Unique in the cycle's own lap: a tail's orders are a lap on.
    const std::int64_t id = kFirstLapId + (tail ? 2 : 1) * lap + position;
    const std::int64_t remaining = length_ - done_;
    if (mode_ == Mode::Body && remaining <= restore_needs() + step_) {
        mode_ = Mode::Spare;
        spare_left_ = remaining - restore_needs();
        if (spare_left_ < 0) {
            throw std::logic_error("tape: a cycle left its restore too little room");
        }
    }
    if (mode_ == Mode::Spare && spare_left_ == 0) {
        mode_ = Mode::Restore;
        plan_ = plan_restore();
        plan_at_ = 0;
        if (static_cast<std::int64_t>(plan_.size()) != remaining) {
            throw std::logic_error("tape: a restore of " + std::to_string(plan_.size())
                                   + " commands in " + std::to_string(remaining) + " slots");
        }
    }
    OrderCommand cmd{};
    switch (mode_) {
    case Mode::Body:
        cmd = body(id);
        ++counts_.body;
        break;
    case Mode::Spare: {
        const std::int64_t needs = restore_needs();
        cmd = spare(id);
        apply(cmd);
        if (restore_needs() != needs) {
            throw std::logic_error("tape: a spare command changed what the restore needs");
        }
        --spare_left_;
        ++counts_.spare;
        ++done_;
        if (tail && cmd.order_id >= kFirstLapId) {
            cmd.order_id -= lap;
        }
        return cmd;
    }
    case Mode::Restore:
        cmd = plan_[plan_at_++];
        ++counts_.restore;
        break;
    }
    apply(cmd);
    ++done_;
    if (tail && cmd.order_id >= kFirstLapId) {
        cmd.order_id -= lap;
    }
    return cmd;
}

OrderCommand CycleGenerator::body(std::int64_t id) {
    const Best now = best();
    if (chance(aggressive_share_)) {
        if (std::optional<OrderCommand> taken = aggressive(id, now); taken.has_value()) {
            return *taken;
        }
    }

    enum class Kind { Place, Cancel, Move };
    const double u = uniform();
    Kind kind = u < config_.venue_place_share                                ? Kind::Place
                : u < config_.venue_place_share + config_.venue_cancel_share ? Kind::Cancel
                                                                             : Kind::Move;
    const auto depth = static_cast<double>(book_.order_count());
    const auto wanted = static_cast<double>(target_);
    if (depth < wanted * 0.95) {
        kind = Kind::Place;
    } else if (config_.venue_hold_depth && depth > wanted * 1.05 && kind == Kind::Place) {
        kind = Kind::Cancel;
    }
    std::optional<std::size_t> target;
    if (kind != Kind::Place) {
        target = pick_live();
        if (!target.has_value()) {
            kind = Kind::Place;
        }
    }

    OrderCommand cmd{};
    cmd.symbol = symbol_id_;
    if (kind == Kind::Place) {
        const OrderAction side = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.uid = chance(config_.venue_maker_placements) ? maker() : taker();
        cmd.action = side;
        cmd.order_type = OrderType::GTC;
        cmd.price = passive_price(side, now);
        cmd.size = lots();
        cmd.reserve_bid_price =
            side == OrderAction::BID ? cmd.price + config_.venue_max_distance : 0;
        cmd.order_id = id;
        return cmd;
    }
    const Live order = live_[*target];
    cmd.order_id = order.id;
    cmd.uid = order.uid;
    if (kind == Kind::Cancel) {
        cmd.command = OrderCommandType::CANCEL_ORDER;
        live_[*target] = live_.back();
        live_.pop_back();
    } else {
        cmd.command = OrderCommandType::MOVE_ORDER;
        const std::int64_t price =
            passive_price(order.is_bid ? OrderAction::BID : OrderAction::ASK, now);
        cmd.price = order.is_bid ? std::min(price, order.reserve) : price;
    }
    return cmd;
}

std::optional<OrderCommand> CycleGenerator::aggressive(std::int64_t id, const Best& now) {
    const double lean =
        std::tanh(static_cast<double>(mid_ - start_mid_) / static_cast<double>(reversion_ticks_));
    const bool buy = chance(0.5 * (1.0 - lean));
    if ((buy && !now.ask.has_value()) || (!buy && !now.bid.has_value())) {
        return std::nullopt;
    }
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.symbol = symbol_id_;
    cmd.uid = chance(0.9) ? taker() : maker();
    cmd.action = buy ? OrderAction::BID : OrderAction::ASK;
    cmd.order_type = OrderType::IOC;
    cmd.order_id = id;
    if (config_.venue_sweep_levels > 0) {
        book_.fill_l2(static_cast<std::int32_t>(config_.venue_sweep_levels), l2_);
        const auto& levels = buy ? l2_.asks() : l2_.bids();
        std::int64_t total = 0;
        for (const auto& level : levels) {
            total += level.volume;
        }
        cmd.price = levels.back().price;
        cmd.size = std::max<std::int64_t>(total, 1);
    } else {
        const auto through = static_cast<std::int64_t>(pick(3));
        cmd.price = buy ? *now.ask + through : std::max<std::int64_t>(*now.bid - through, 1);
        cmd.size = lots();
    }
    cmd.reserve_bid_price = buy ? cmd.price : 0;
    return cmd;
}

OrderCommand CycleGenerator::spare(std::int64_t id) {
    const Best now = best();
    OrderCommand cmd{};
    cmd.symbol = symbol_id_;
    if (const std::optional<std::size_t> target = pick_live(); target.has_value()) {
        const Live order = live_[*target];
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.order_id = order.id;
        cmd.uid = order.uid;
        const std::int64_t price =
            passive_price(order.is_bid ? OrderAction::BID : OrderAction::ASK, now);
        cmd.price = order.is_bid ? std::min(price, order.reserve) : price;
        return cmd;
    }
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_type = OrderType::IOC;
    cmd.order_id = id;
    cmd.uid = taker();
    cmd.size = 1;
    if (now.bid.has_value() || !now.ask.has_value()) {
        cmd.action = OrderAction::BID;
        cmd.price = now.bid.value_or(start_mid_);
        cmd.reserve_bid_price = cmd.price;
    } else {
        cmd.action = OrderAction::ASK;
        cmd.price = *now.ask;
    }
    return cmd;
}

std::vector<OrderCommand> CycleGenerator::plan_restore() const {
    std::int64_t lowest_ask = std::numeric_limits<std::int64_t>::max();
    std::int64_t highest_bid = std::numeric_limits<std::int64_t>::min();
    for (const StandingOrder& order : standing_) {
        if (order.action == OrderAction::ASK) {
            lowest_ask = std::min(lowest_ask, order.price);
        } else {
            highest_bid = std::max(highest_bid, order.price);
        }
    }
    std::vector<OrderCommand> plan;
    const auto cancel = [&](const core::Order& order) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.symbol = symbol_id_;
        cmd.order_id = order.order_id;
        cmd.uid = order.uid;
        plan.push_back(cmd);
    };
    const std::vector<core::Order> asks = book_.ask_orders();
    const std::vector<core::Order> bids = book_.bid_orders();
    // First the cycle's own orders a standing order put back would trade with.
    for (const core::Order& order : bids) {
        if (order.order_id >= kFirstLapId && order.price >= lowest_ask) {
            cancel(order);
        }
    }
    for (const core::Order& order : asks) {
        if (order.order_id >= kFirstLapId && order.price <= highest_bid) {
            cancel(order);
        }
    }
    // Then standing orders taken placed again, part-filled ones topped up (to their level's back).
    for (const StandingOrder& order : standing_) {
        const std::optional<core::Order> now = book_.find_order(order.id);
        if (!now.has_value()) {
            plan.push_back(placement_of(order, symbol_id_));
        } else if (now->remaining() < order.size) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::INCREASE_ORDER;
            cmd.symbol = symbol_id_;
            cmd.order_id = order.id;
            cmd.uid = order.uid;
            cmd.action = order.action;
            cmd.price = order.price;
            cmd.size = order.size - now->remaining();
            cmd.reserve_bid_price = order.reserve;
            plan.push_back(cmd);
        }
    }
    for (const core::Order& order : bids) {
        if (order.order_id >= kFirstLapId && order.price < lowest_ask) {
            cancel(order);
        }
    }
    for (const core::Order& order : asks) {
        if (order.order_id >= kFirstLapId && order.price > highest_bid) {
            cancel(order);
        }
    }
    return plan;
}

void CycleGenerator::apply(const OrderCommand& cmd) {
    OrderCommand applied = cmd;
    if (cmd.command == OrderCommandType::PLACE_ORDER
        || cmd.command == OrderCommandType::INCREASE_ORDER) {
        applied.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }
    const CommandResultCode code = book_.process(applied);
    for (core::EventRef ref = applied.matcher_event; ref != core::kNoEvent; ref = pool_[ref].next) {
        const core::MatcherTradeEvent& event = pool_[ref];
        if (event.event_type == core::MatcherEventType::TRADE) {
            ++counts_.trades;
            if (event.matched_order_id < kFirstLapId) {
                const auto at = static_cast<std::size_t>(event.matched_order_id - first_standing_);
                if (at >= touched_.size()) {
                    throw std::logic_error("tape: a trade with another symbol's standing order");
                }
                if (touched_[at] == 0) {
                    touched_[at] = 1;
                    ++touched_count_;
                }
                if (event.matched_order_completed && touched_[at] != 2) {
                    touched_[at] = 2;
                    ++filled_count_;
                }
            }
        } else if (event.event_type != core::MatcherEventType::REJECT
                   && event.event_type != core::MatcherEventType::REDUCE) {
            throw std::logic_error("tape: an event the generator does not follow");
        }
    }
    pool_.release_chain(applied.matcher_event);
    if (code != CommandResultCode::SUCCESS) {
        throw std::logic_error(std::string{"tape: the book refused a "}
                               + std::string{core::name(cmd.command)} + ": "
                               + std::string{core::name(code)});
    }
    if (cmd.order_id < kFirstLapId
        && (cmd.command == OrderCommandType::PLACE_ORDER
            || cmd.command == OrderCommandType::INCREASE_ORDER)) {
        const auto at = static_cast<std::size_t>(cmd.order_id - first_standing_);
        filled_count_ -= touched_[at] == 2 ? 1 : 0;
        touched_count_ -= touched_[at] != 0 ? 1 : 0;
        touched_[at] = 0;
        return;
    }
    if (cmd.command == OrderCommandType::PLACE_ORDER && cmd.order_type == OrderType::GTC
        && book_.find_order(cmd.order_id).has_value()) {
        live_.push_back(Live{.id = cmd.order_id,
                             .uid = cmd.uid,
                             .reserve = cmd.reserve_bid_price,
                             .is_bid = cmd.action == OrderAction::BID});
    }
}

bool CycleGenerator::at_standing() const {
    if (book_.order_count() != standing_.size()) {
        return false;
    }
    return std::ranges::all_of(standing_, [&](const StandingOrder& order) {
        const std::optional<core::Order> now = book_.find_order(order.id);
        return now.has_value() && now->price == order.price && now->remaining() == order.size
               && now->uid == order.uid && now->action == order.action;
    });
}

namespace {

// A command's first byte: its kind in the low three bits, then flags.
constexpr std::uint8_t kPlaceGtc = 0;
constexpr std::uint8_t kPlaceIoc = 1;
constexpr std::uint8_t kCancel = 2;
constexpr std::uint8_t kMove = 3;
constexpr std::uint8_t kIncrease = 4;
constexpr std::uint8_t kKindMask = 0x07;
constexpr std::uint8_t kBid = 0x08;
constexpr std::uint8_t kStandingId = 0x10; ///< the id is written whole, not implied or aged
constexpr unsigned kReserveShift = 5; ///< two bits: none, the price, price + offset, written
constexpr std::uint8_t kReservePrice = 1;
constexpr std::uint8_t kReserveOffset = 2;
constexpr std::uint8_t kReserveWritten = 3;

void put_varint(std::vector<std::byte>& out, std::uint64_t value) {
    while (value >= 0x80U) {
        out.push_back(static_cast<std::byte>((value & 0x7fU) | 0x80U));
        value >>= 7U;
    }
    out.push_back(static_cast<std::byte>(value));
}

[[nodiscard]] constexpr std::uint64_t zigzag(std::int64_t value) noexcept {
    return (static_cast<std::uint64_t>(value) << 1U) ^ static_cast<std::uint64_t>(value >> 63);
}

[[nodiscard]] constexpr std::int64_t unzigzag(std::uint64_t value) noexcept {
    return static_cast<std::int64_t>(value >> 1U) ^ -static_cast<std::int64_t>(value & 1U);
}

struct Reader {
    const std::byte* at;
    const std::byte* end;

    [[nodiscard]] bool byte(std::uint8_t& out) noexcept {
        if (at == end) {
            return false;
        }
        out = static_cast<std::uint8_t>(*at++);
        return true;
    }
    [[nodiscard]] bool varint(std::uint64_t& out) noexcept {
        std::uint64_t value = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            if (at == end) {
                return false;
            }
            const auto b = static_cast<std::uint8_t>(*at++);
            value |= static_cast<std::uint64_t>(b & 0x7fU) << shift;
            if ((b & 0x80U) == 0) {
                out = value;
                return true;
            }
        }
        return false;
    }
    [[nodiscard]] bool signed_varint(std::int64_t& out) noexcept {
        std::uint64_t raw = 0;
        if (!varint(raw)) {
            return false;
        }
        out = unzigzag(raw);
        return true;
    }
};

[[nodiscard]] bool has_more(const OrderCommand& cmd) noexcept {
    const OrderCommand plain{};
    return cmd.timestamp != 0 || cmd.events_group != 0 || cmd.display_size != 0
           || cmd.stop_price != 0 || cmd.expire_time != 0 || cmd.user_cookie != 0
           || cmd.service_flags != 0 || cmd.post_only || cmd.stp != plain.stp || cmd.client_seq != 0
           || cmd.session_id != 0;
}

} // namespace

void encode_commands(const FrameCodec& codec,
                     std::span<const OrderCommand> commands,
                     std::int64_t first,
                     std::span<const std::uint32_t> symbols,
                     std::vector<std::byte>& out) {
    if (symbols.size() < commands.size()) {
        throw std::logic_error("tape: fewer symbols than commands to encode");
    }
    for (std::size_t i = 0; i < commands.size(); ++i) {
        const OrderCommand& cmd = commands[i];
        const std::int64_t position = first + static_cast<std::int64_t>(i);
        const auto refuse = [&](const char* why) {
            throw std::logic_error("tape: position " + std::to_string(position)
                                   + ": the tape's form holds no "
                                   + std::string{core::name(cmd.command)} + " " + why);
        };
        if (cmd.symbol != codec.first_symbol + static_cast<std::int32_t>(symbols[i])) {
            refuse("of a symbol the schedule did not draw there");
        }
        if (has_more(cmd)) {
            refuse("with fields beyond the venue's");
        }
        std::uint8_t kind = 0;
        bool placed = false;
        bool priced = true;
        bool sized = false;
        switch (cmd.command) {
        case OrderCommandType::PLACE_ORDER:
            if (cmd.order_type != OrderType::GTC && cmd.order_type != OrderType::IOC) {
                refuse("of that order type");
            }
            kind = cmd.order_type == OrderType::GTC ? kPlaceGtc : kPlaceIoc;
            placed = true;
            sized = true;
            break;
        case OrderCommandType::CANCEL_ORDER:
            kind = kCancel;
            priced = false;
            break;
        case OrderCommandType::MOVE_ORDER:
            kind = kMove;
            break;
        case OrderCommandType::INCREASE_ORDER:
            kind = kIncrease;
            sized = true;
            break;
        default:
            refuse("at all");
        }
        if (!placed && cmd.order_type != OrderType::GTC) {
            refuse("with an order type");
        }
        if ((!priced && cmd.price != 0) || (!sized && cmd.size != 0)) {
            refuse("with a price or size it does not take");
        }
        if (cmd.uid < codec.first_uid) {
            refuse("of a uid below the first");
        }
        std::uint8_t head = kind;
        head |= cmd.action == OrderAction::BID ? kBid : 0;
        const bool standing = cmd.order_id < codec.first_lap_id;
        head |= standing ? kStandingId : 0;
        const std::int64_t implied = codec.first_lap_id + codec.lap + position;
        if (!standing && (placed ? cmd.order_id != implied : cmd.order_id >= implied)) {
            refuse(placed ? "placing an id its position does not imply"
                          : "of an order not placed before it");
        }
        std::uint8_t reserve = kReserveWritten;
        if (cmd.reserve_bid_price == 0) {
            reserve = 0;
        } else if (cmd.reserve_bid_price == cmd.price) {
            reserve = kReservePrice;
        } else if (cmd.reserve_bid_price == cmd.price + codec.reserve_offset) {
            reserve = kReserveOffset;
        }
        head |= static_cast<std::uint8_t>(reserve << kReserveShift);
        out.push_back(static_cast<std::byte>(head));
        put_varint(out, static_cast<std::uint64_t>(cmd.uid - codec.first_uid));
        if (standing) {
            put_varint(out, zigzag(cmd.order_id));
        } else if (!placed) {
            put_varint(out, static_cast<std::uint64_t>(implied - cmd.order_id));
        }
        if (priced) {
            put_varint(out, zigzag(cmd.price - codec.base_price));
        }
        if (sized) {
            put_varint(out, zigzag(cmd.size));
        }
        if (reserve == kReserveWritten) {
            put_varint(out, zigzag(cmd.reserve_bid_price - cmd.price));
        }
    }
}

bool decode_commands(const FrameCodec& codec,
                     std::span<const std::byte> bytes,
                     std::int64_t first,
                     std::span<const std::uint32_t> symbols,
                     std::span<OrderCommand> out) {
    if (symbols.size() < out.size()) {
        return false;
    }
    Reader in{bytes.data(), bytes.data() + bytes.size()};
    for (std::size_t i = 0; i < out.size(); ++i) {
        std::uint8_t head = 0;
        std::uint64_t uid = 0;
        if (!in.byte(head) || (head & 0x80U) != 0 || !in.varint(uid)) {
            return false;
        }
        OrderCommand cmd{};
        cmd.symbol = codec.first_symbol + static_cast<std::int32_t>(symbols[i]);
        cmd.uid = codec.first_uid + static_cast<std::int64_t>(uid);
        cmd.action = (head & kBid) != 0 ? OrderAction::BID : OrderAction::ASK;
        bool placed = false;
        bool priced = true;
        bool sized = false;
        switch (head & kKindMask) {
        case kPlaceGtc:
        case kPlaceIoc:
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.order_type = (head & kKindMask) == kPlaceGtc ? OrderType::GTC : OrderType::IOC;
            placed = true;
            sized = true;
            break;
        case kCancel:
            cmd.command = OrderCommandType::CANCEL_ORDER;
            priced = false;
            break;
        case kMove:
            cmd.command = OrderCommandType::MOVE_ORDER;
            break;
        case kIncrease:
            cmd.command = OrderCommandType::INCREASE_ORDER;
            sized = true;
            break;
        default:
            return false;
        }
        const std::int64_t implied =
            codec.first_lap_id + codec.lap + first + static_cast<std::int64_t>(i);
        if ((head & kStandingId) != 0) {
            if (!in.signed_varint(cmd.order_id)) {
                return false;
            }
        } else if (placed) {
            cmd.order_id = implied;
        } else {
            std::uint64_t age = 0;
            if (!in.varint(age)) {
                return false;
            }
            cmd.order_id = implied - static_cast<std::int64_t>(age);
        }
        if (priced) {
            std::int64_t price = 0;
            if (!in.signed_varint(price)) {
                return false;
            }
            cmd.price = codec.base_price + price;
        }
        if (sized && !in.signed_varint(cmd.size)) {
            return false;
        }
        switch ((head >> kReserveShift) & 0x03U) {
        case kReservePrice:
            cmd.reserve_bid_price = cmd.price;
            break;
        case kReserveOffset:
            cmd.reserve_bid_price = cmd.price + codec.reserve_offset;
            break;
        case kReserveWritten: {
            std::int64_t delta = 0;
            if (!in.signed_varint(delta)) {
                return false;
            }
            cmd.reserve_bid_price = cmd.price + delta;
            break;
        }
        default:
            break;
        }
        out[i] = cmd;
    }
    return in.at == in.end;
}

namespace {

constexpr std::uint64_t kHeaderBytes = 4'096;
static_assert(sizeof(TapeHeader) <= kHeaderBytes);
constexpr std::int64_t kWindow = std::int64_t{1} << 20;

struct File {
    std::FILE* handle = nullptr;
    ~File() {
        if (handle != nullptr) {
            static_cast<void>(std::fclose(handle));
        }
    }
};

[[nodiscard]] FrameCodec codec_of(const TapeHeader& h) {
    return FrameCodec{.lap = h.commands,
                      .first_lap_id = h.first_lap_id,
                      .first_uid = h.first_uid,
                      .base_price = h.base_price,
                      .reserve_offset = h.reserve_offset,
                      .first_symbol = h.first_symbol};
}

[[nodiscard]] bool same_command(const OrderCommand& a, const OrderCommand& b) noexcept {
    return a.command == b.command && a.symbol == b.symbol && a.uid == b.uid
           && a.order_id == b.order_id && a.price == b.price && a.size == b.size
           && a.reserve_bid_price == b.reserve_bid_price && a.action == b.action
           && a.order_type == b.order_type;
}

// Each frame is decoded back before it is kept, so an encoding that loses a field fails here.
void seal_frame(const FrameCodec& codec,
                std::span<const OrderCommand> commands,
                std::int64_t first,
                std::span<const std::uint32_t> symbols,
                std::vector<std::byte>& encoded,
                std::vector<std::byte>& packed,
                std::vector<OrderCommand>& check,
                std::vector<std::byte>& sealed) {
    encoded.clear();
    encode_commands(codec, commands, first, symbols, encoded);
    const std::span<OrderCommand> back = std::span{check}.first(commands.size());
    if (!decode_commands(codec, encoded, first, symbols, back)
        || !std::ranges::equal(commands, back, same_command)) {
        throw std::logic_error("tape: a frame at position " + std::to_string(first)
                               + " does not read back");
    }
    core::compress_block_into(encoded, core::CompressionLevel::HIGH, packed);
    const bool lz4 = !packed.empty() && packed.size() < encoded.size();
    const std::vector<std::byte>& body = lz4 ? packed : encoded;
    const auto length = static_cast<std::uint32_t>(encoded.size());
    sealed.resize(kFramePrefixBytes + body.size());
    sealed[0] = static_cast<std::byte>(lz4 ? 1 : 0);
    for (std::size_t b = 0; b < 4; ++b) {
        sealed[1 + b] = static_cast<std::byte>((length >> (8U * b)) & 0xffU);
    }
    std::memcpy(sealed.data() + kFramePrefixBytes, body.data(), body.size());
}

} // namespace

WriteResult write_tape(const TapeSpec& spec,
                       const std::string& path,
                       unsigned threads,
                       std::ostream* progress) {
    WriteResult result;
    const auto began = std::chrono::steady_clock::now();
    if (std::string why = refusal(spec); !why.empty()) {
        result.error = why;
        return result;
    }
    threads = std::max(1U, threads);
    const Schedule schedule{spec};
    const Layout layout = make_layout(spec, schedule, threads);
    const StandingBooks standing{spec};
    const std::size_t symbols = schedule.symbols();
    const std::int64_t lap = spec.commands;

    std::vector<unsigned> owner(symbols, 0);
    {
        std::vector<std::size_t> order(symbols);
        for (std::size_t s = 0; s < symbols; ++s) {
            order[s] = s;
        }
        std::ranges::sort(
            order, [&](std::size_t a, std::size_t b) { return layout.slots[a] > layout.slots[b]; });
        std::vector<std::int64_t> load(threads, 0);
        for (const std::size_t s : order) {
            const auto least = static_cast<unsigned>(std::ranges::min_element(load) - load.begin());
            owner[s] = least;
            load[least] += layout.slots[s];
        }
    }

    const std::string partial = path + ".part";
    File file;
    file.handle = std::fopen(partial.c_str(), "wb");
    if (file.handle == nullptr) {
        result.error = "cannot write " + partial;
        return result;
    }
    static_cast<void>(std::setvbuf(file.handle, nullptr, _IOFBF, 8U << 20U));
    std::uint64_t offset = 0;
    bool written = true;
    const auto put = [&](std::span<const std::byte> bytes) {
        written =
            written && std::fwrite(bytes.data(), 1, bytes.size(), file.handle) == bytes.size();
        offset += bytes.size();
    };

    TapeHeader header;
    header.spec_hash = spec_hash(spec);
    header.seed = spec.seed;
    header.commands = lap;
    header.symbols = static_cast<std::int32_t>(symbols);
    header.first_symbol = spec.workload.symbol_id;
    header.standing = static_cast<std::int64_t>(standing.total());
    header.first_uid = spec.workload.first_uid;
    header.base_price = spec.workload.venue_start_price;
    header.reserve_offset = spec.workload.venue_max_distance;
    const FrameCodec codec = codec_of(header);
    const std::vector<std::byte> zeros(kHeaderBytes);
    put(zeros);
    header.schedule_at = offset;
    put(std::as_bytes(schedule.thresholds()));
    put(std::as_bytes(schedule.aliases()));
    header.starts_at = offset;
    put(std::as_bytes(std::span{layout.start}));
    header.standing_at = offset;
    {
        core::JournalWriter writer{
            core::JournalWriter::Config{.buffer_size = 1U << 20U, .compress_threshold = 2048}};
        const std::vector<OrderCommand> placements = standing.placements(spec);
        for (std::size_t i = 0; i < placements.size(); ++i) {
            if (writer.should_flush()) {
                put(writer.take_block());
            }
            writer.append(placements[i], static_cast<std::int64_t>(i));
        }
        if (!writer.empty()) {
            put(writer.take_block());
        }
    }
    header.standing_bytes = offset - header.standing_at;
    header.frames_at = offset;

    const std::int64_t window = std::min<std::int64_t>(
        kWindow, (lap + Schedule::kBlock - 1) / Schedule::kBlock * Schedule::kBlock);
    const std::int64_t windows = (lap + window - 1) / window;
    const auto frames_a_window =
        static_cast<std::size_t>((window + static_cast<std::int64_t>(kFrameCommands) - 1)
                                 / static_cast<std::int64_t>(kFrameCommands));
    std::vector<std::uint32_t> drawn(static_cast<std::size_t>(window));
    std::vector<OrderCommand> commands(static_cast<std::size_t>(window));
    std::vector<std::vector<std::byte>> sealed(frames_a_window);
    std::vector<std::uint64_t> index;
    index.reserve(static_cast<std::size_t>((lap + static_cast<std::int64_t>(kFrameCommands) - 1)
                                           / static_cast<std::int64_t>(kFrameCommands))
                  + 1);
    std::vector<std::unique_ptr<CycleGenerator>> first(symbols);
    std::vector<std::unique_ptr<CycleGenerator>> second(symbols);
    std::mutex failure_lock;
    std::string failure;
    std::atomic<bool> failed{false};
    const auto fail = [&](const std::string& why) {
        const std::lock_guard guard{failure_lock};
        if (failure.empty()) {
            failure = why;
        }
        failed.store(true);
    };
    std::barrier sync{static_cast<std::ptrdiff_t>(threads)};
    int last_said = -1;
    const auto say = [&](int pass, std::int64_t w) {
        if (progress == nullptr) {
            return;
        }
        const int percent = static_cast<int>(100 * (w + 1) / windows);
        const int step = pass * 1'000 + percent / 10;
        if (step != last_said) {
            last_said = step;
            *progress << "  tape: " << (pass == 1 ? "heads " : "writing ") << percent << "%\n"
                      << std::flush;
        }
    };

    const auto work = [&](unsigned t) {
        std::vector<std::byte> encoded;
        std::vector<std::byte> packed;
        std::vector<OrderCommand> check(kFrameCommands);
        try {
            for (std::size_t s = 0; s < symbols; ++s) {
                if (owner[s] == t && layout.slots[s] > 0) {
                    first[s] =
                        std::make_unique<CycleGenerator>(spec, s, layout.slots[s], standing.of(s));
                }
            }
        } catch (const std::exception& e) {
            fail(e.what());
        }
        for (int pass = 1; pass <= 2; ++pass) {
            for (std::int64_t w = 0; w < windows; ++w) {
                const std::int64_t from = w * window;
                const std::int64_t length = std::min(window, lap - from);
                const std::int64_t blocks = (length + Schedule::kBlock - 1) / Schedule::kBlock;
                for (std::int64_t b = t; b < blocks; b += threads) {
                    const std::int64_t at = b * Schedule::kBlock;
                    schedule.draw(from + at,
                                  std::span{drawn}.subspan(static_cast<std::size_t>(at),
                                                           static_cast<std::size_t>(std::min(
                                                               Schedule::kBlock, length - at))));
                }
                sync.arrive_and_wait();
                if (!failed.load(std::memory_order_relaxed)) {
                    try {
                        for (std::int64_t k = 0; k < length; ++k) {
                            const std::uint32_t s = drawn[static_cast<std::size_t>(k)];
                            if (owner[s] != t) {
                                continue;
                            }
                            const std::int64_t position = from + k;
                            const bool head = position >= layout.start[s];
                            if (pass == 1) {
                                if (head) {
                                    static_cast<void>(first[s]->next(position, false));
                                }
                                continue;
                            }
                            if (!head) {
                                commands[static_cast<std::size_t>(k)] =
                                    first[s]->next(position, true);
                                continue;
                            }
                            if (second[s] == nullptr) {
                                if (first[s]->done() != first[s]->length()
                                    || !first[s]->at_standing()) {
                                    throw std::logic_error("tape: symbol " + std::to_string(s)
                                                           + "'s cycle did not close");
                                }
                                first[s].reset();
                                second[s] = std::make_unique<CycleGenerator>(
                                    spec, s, layout.slots[s], standing.of(s));
                            }
                            commands[static_cast<std::size_t>(k)] =
                                second[s]->next(position, false);
                        }
                    } catch (const std::exception& e) {
                        fail(e.what());
                    }
                }
                sync.arrive_and_wait();
                if (pass == 1) {
                    if (t == 0) {
                        say(pass, w);
                    }
                    continue;
                }
                const auto frames = static_cast<std::size_t>(
                    (length + static_cast<std::int64_t>(kFrameCommands) - 1)
                    / static_cast<std::int64_t>(kFrameCommands));
                if (!failed.load(std::memory_order_relaxed)) {
                    try {
                        for (std::size_t c = t; c < frames; c += threads) {
                            const std::size_t begin = c * kFrameCommands;
                            const std::size_t count =
                                std::min(begin + kFrameCommands, static_cast<std::size_t>(length))
                                - begin;
                            seal_frame(codec, std::span{commands}.subspan(begin, count),
                                       from + static_cast<std::int64_t>(begin),
                                       std::span{drawn}.subspan(begin, count), encoded, packed,
                                       check, sealed[c]);
                        }
                    } catch (const std::exception& e) {
                        fail(e.what());
                    }
                }
                sync.arrive_and_wait();
                if (t == 0 && !failed.load(std::memory_order_relaxed)) {
                    for (std::size_t c = 0; c < frames; ++c) {
                        index.push_back(offset);
                        put(sealed[c]);
                    }
                    say(pass, w);
                }
            }
        }
    };
    {
        std::vector<std::jthread> workers;
        for (unsigned t = 0; t < threads; ++t) {
            workers.emplace_back(work, t);
        }
    }
    if (failed.load()) {
        result.error = failure;
        static_cast<void>(std::remove(partial.c_str()));
        return result;
    }
    for (std::size_t s = 0; s < symbols; ++s) {
        const std::int64_t head = layout.slots[s] - layout.tail[s];
        const bool closed = second[s] != nullptr  ? second[s]->done() == head
                            : first[s] != nullptr ? first[s]->done() == layout.slots[s] && head == 0
                                                  : layout.slots[s] == 0;
        if (!closed) {
            result.error =
                "tape: symbol " + std::to_string(s) + "'s cycle did not run to its length";
            static_cast<void>(std::remove(partial.c_str()));
            return result;
        }
    }
    index.push_back(offset);
    header.index_at = offset;
    header.frame_count = index.size() - 1;
    put(std::as_bytes(std::span{index}));
    header.complete = 1;
    written = written && std::fseek(file.handle, 0, SEEK_SET) == 0
              && std::fwrite(&header, sizeof header, 1, file.handle) == 1
              && std::fflush(file.handle) == 0;
    const int closed = std::fclose(file.handle);
    file.handle = nullptr;
    if (!written || closed != 0 || std::rename(partial.c_str(), path.c_str()) != 0) {
        result.error = "cannot write " + path;
        static_cast<void>(std::remove(partial.c_str()));
        return result;
    }
    result.ok = true;
    result.bytes = offset;
    result.seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - began).count();
    return result;
}

std::unique_ptr<TapeFile> TapeFile::open(const std::string& path,
                                         bool in_memory,
                                         std::string& error) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        error = "no tape at " + path;
        return nullptr;
    }
    struct stat about{};
    if (::fstat(fd, &about) != 0 || static_cast<std::uint64_t>(about.st_size) < kHeaderBytes) {
        ::close(fd);
        error = path + " is not a tape";
        return nullptr;
    }
    std::unique_ptr<TapeFile> tape{new TapeFile{}};
    tape->size_ = static_cast<std::uint64_t>(about.st_size);
    std::array<std::byte, sizeof(TapeHeader)> front{};
    const bool read =
        ::pread(fd, front.data(), front.size(), 0) == static_cast<ssize_t>(front.size());
    std::memcpy(&tape->header_, front.data(), front.size());
    if (!read
        || std::memcmp(tape->header_.magic, TapeHeader{}.magic, sizeof tape->header_.magic) != 0) {
        ::close(fd);
        error = path + " is not a tape";
        return nullptr;
    }
    const TapeHeader& h = tape->header_;
    if (h.generator != kGeneratorVersion || h.complete != 1 || h.index_at > tape->size_
        || (tape->size_ - h.index_at) / sizeof(std::uint64_t) < h.frame_count + 1
        || h.symbols < 1) {
        ::close(fd);
        error = path + " is not a whole tape of this generator (version "
                + std::to_string(kGeneratorVersion) + ")";
        return nullptr;
    }
    void* at = nullptr;
    if (in_memory) {
        at = ::mmap(nullptr, tape->size_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1,
                    0);
        if (at != MAP_FAILED) {
            auto* bytes = static_cast<char*>(at);
            std::uint64_t done = 0;
            while (done < tape->size_) {
                const std::size_t ask = static_cast<std::size_t>(
                    std::min<std::uint64_t>(tape->size_ - done, 64U << 20U));
                const ssize_t got = ::pread(fd, bytes + done, ask, static_cast<off_t>(done));
                if (got <= 0) {
                    break;
                }
                done += static_cast<std::uint64_t>(got);
            }
            if (done != tape->size_) {
                ::munmap(at, tape->size_);
                at = MAP_FAILED;
            }
        }
    } else {
        at = ::mmap(nullptr, tape->size_, PROT_READ, MAP_SHARED, fd, 0);
        if (at != MAP_FAILED) {
            static_cast<void>(::madvise(at, tape->size_, MADV_SEQUENTIAL));
        }
    }
    ::close(fd);
    if (at == MAP_FAILED) {
        error = "cannot " + std::string{in_memory ? "read " : "map "} + path;
        return nullptr;
    }
    tape->data_ = static_cast<const std::byte*>(at);
    tape->mapped_ = true;

    const auto symbols = static_cast<std::size_t>(h.symbols);
    if (h.schedule_at + symbols * (sizeof(std::uint64_t) + sizeof(std::uint32_t)) > h.starts_at
        || h.starts_at + symbols * sizeof(std::int64_t) > h.standing_at) {
        error = path + " is not a whole tape of this generator (its tables)";
        return nullptr;
    }
    std::vector<std::uint64_t> threshold(symbols);
    std::vector<std::uint32_t> alias(symbols);
    std::memcpy(threshold.data(), tape->data_ + h.schedule_at, symbols * sizeof(std::uint64_t));
    std::memcpy(alias.data(), tape->data_ + h.schedule_at + symbols * sizeof(std::uint64_t),
                symbols * sizeof(std::uint32_t));
    if (std::ranges::any_of(alias, [&](std::uint32_t a) { return a >= symbols; })) {
        error = path + ": its schedule does not read";
        return nullptr;
    }
    tape->schedule_ = std::make_unique<Schedule>(h.seed, std::move(threshold), std::move(alias));
    tape->codec_ = codec_of(h);
    tape->starts_.resize(symbols);
    std::memcpy(tape->starts_.data(), tape->data_ + h.starts_at,
                tape->starts_.size() * sizeof(std::int64_t));
    tape->index_.resize(h.frame_count + 1);
    std::memcpy(tape->index_.data(), tape->data_ + h.index_at,
                tape->index_.size() * sizeof(std::uint64_t));
    const auto per_frame = static_cast<std::int64_t>(kFrameCommands);
    if (static_cast<std::int64_t>(h.frame_count) != (h.commands + per_frame - 1) / per_frame
        || tape->index_.front() != h.frames_at || tape->index_.back() != h.index_at
        || !std::ranges::is_sorted(tape->index_)) {
        error = path + " is not a whole tape of this generator (its index)";
        return nullptr;
    }
    tape->standing_.reserve(static_cast<std::size_t>(h.standing));
    const core::JournalEnd end = core::read_journal(
        std::span<const std::byte>{tape->data_ + h.standing_at, h.standing_bytes},
        [&](const OrderCommand& cmd, std::int64_t) { tape->standing_.push_back(cmd); });
    if (end != core::JournalEnd::CLEAN
        || static_cast<std::int64_t>(tape->standing_.size()) != h.standing) {
        error = path + ": its standing books do not read";
        return nullptr;
    }
    return tape;
}

TapeFile::~TapeFile() {
    if (mapped_) {
        ::munmap(const_cast<std::byte*>(data_), size_);
    }
}

std::span<const std::byte> TapeFile::frame(std::size_t at) const noexcept {
    return {data_ + index_[at], index_[at + 1] - index_[at]};
}

std::int64_t decode_frame(const TapeFile& tape,
                          std::size_t frame,
                          std::int64_t lap,
                          std::span<OrderCommand> out,
                          FrameScratch& scratch) {
    const TapeHeader& h = tape.header();
    const std::span<const std::byte> bytes = tape.frame(frame);
    const std::int64_t first =
        static_cast<std::int64_t>(frame) * static_cast<std::int64_t>(kFrameCommands);
    const std::int64_t count =
        std::min<std::int64_t>(static_cast<std::int64_t>(kFrameCommands), h.commands - first);
    if (bytes.size() < kFramePrefixBytes || count <= 0
        || static_cast<std::size_t>(count) > out.size()) {
        return -1;
    }
    const auto form = static_cast<std::uint8_t>(bytes[0]);
    std::uint32_t length = 0;
    for (std::size_t b = 0; b < 4; ++b) {
        length |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(bytes[1 + b])) << (8U * b);
    }
    std::span<const std::byte> encoded = bytes.subspan(kFramePrefixBytes);
    if (form == 1) {
        if (scratch.bytes.size() < length) {
            scratch.bytes.resize(length);
        }
        const std::span<std::byte> plain = std::span{scratch.bytes}.first(length);
        if (!core::decompress_block_into(encoded, plain)) {
            return -1;
        }
        encoded = plain;
    } else if (form != 0 || encoded.size() != length) {
        return -1;
    }
    const auto n = static_cast<std::size_t>(count);
    if (scratch.symbols.size() < n) {
        scratch.symbols.resize(n);
    }
    const std::span<std::uint32_t> symbols = std::span{scratch.symbols}.first(n);
    tape.schedule().draw(first, symbols);
    if (!decode_commands(tape.codec(), encoded, first, symbols, out.first(n))) {
        return -1;
    }
    const std::int64_t rebase = lap * h.commands;
    const std::span<const std::int64_t> starts = tape.starts();
    std::size_t written = 0;
    for (std::size_t i = 0; i < n; ++i) {
        if (lap == 0 && first + static_cast<std::int64_t>(i) < starts[symbols[i]]) {
            continue; // the warm-up's: a cycle that began in a lap never played
        }
        OrderCommand& cmd = out[written];
        if (written != i) {
            cmd = out[i];
        }
        if (cmd.order_id >= h.first_lap_id) {
            cmd.order_id += rebase;
        }
        ++written;
    }
    return static_cast<std::int64_t>(written);
}

LapCheck::Lap LapCheck::end(std::span<const std::uint64_t> cells) {
    if (cells.size() != start_.size()) {
        throw std::logic_error("tape: a lap's counters are not the ones it began with");
    }
    Lap lap;
    std::vector<std::uint64_t> delta(cells.size());
    for (std::size_t i = 0; i < cells.size(); ++i) {
        delta[i] = cells[i] - start_[i];
        lap.commands += delta[i];
    }
    lap.first = previous_.empty();
    lap.same = lap.first || delta == previous_;
    if (!lap.same) {
        for (std::size_t i = 0; i < delta.size(); ++i) {
            if (delta[i] != previous_[i]) {
                lap.differing.push_back(i);
            }
        }
        lap.before = previous_;
        lap.now = delta;
    }
    previous_ = std::move(delta);
    start_.assign(cells.begin(), cells.end());
    return lap;
}

double laps_funded(std::span<const std::array<std::int64_t, 2>> before,
                   std::span<const std::array<std::int64_t, 2>> after) {
    double fewest = std::numeric_limits<double>::infinity();
    for (std::size_t u = 0; u < std::min(before.size(), after.size()); ++u) {
        for (std::size_t c = 0; c < 2; ++c) {
            const std::int64_t drain = before[u][c] - after[u][c];
            if (drain > 0) {
                fewest =
                    std::min(fewest, static_cast<double>(after[u][c]) / static_cast<double>(drain));
            }
        }
    }
    return fewest;
}

TapePlayer::TapePlayer(const TapeFile& tape, unsigned decoders, std::span<const int> cpus)
    : tape_{&tape} {
    const unsigned count = std::max(1U, decoders);
    for (unsigned d = 0; d < count; ++d) {
        auto decoder = std::make_unique<Decoder>();
        for (Slot& slot : decoder->slots) {
            slot.commands.resize(kFrameCommands);
        }
        decoders_.push_back(std::move(decoder));
    }
    for (unsigned d = 0; d < count; ++d) {
        const int cpu = cpus.empty() ? -1 : cpus[d % cpus.size()];
        decoders_[d]->thread = std::thread{[this, d, cpu] { decode(d, cpu); }};
    }
}

TapePlayer::~TapePlayer() {
    stop_.store(true, std::memory_order_release);
    for (const auto& decoder : decoders_) {
        if (decoder->thread.joinable()) {
            decoder->thread.join();
        }
    }
}

void TapePlayer::decode(std::size_t index, int cpu) {
    if (cpu >= 0) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(static_cast<std::size_t>(cpu), &set);
        static_cast<void>(::pthread_setaffinity_np(::pthread_self(), sizeof set, &set));
    }
    FrameScratch scratch;
    const std::uint64_t frames = tape_->frames();
    const std::uint64_t step = decoders_.size();
    Decoder& self = *decoders_[index];
    for (std::uint64_t g = index, k = 0;; g += step, ++k) {
        Slot& slot = self.slots[k % kSlots];
        for (std::uint32_t spins = 0; slot.full.load(std::memory_order_acquire); ++spins) {
            if (stop_.load(std::memory_order_acquire)) {
                return;
            }
            if (spins < 1'000) {
                spin_pause();
            } else if (spins < 2'000) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds{50});
            }
        }
        if (stop_.load(std::memory_order_acquire)) {
            return;
        }
        const auto lap = static_cast<std::int64_t>(g / frames);
        const std::size_t frame = g % frames;
        const std::int64_t count = decode_frame(*tape_, frame, lap, slot.commands, scratch);
        if (count < 0) {
            failed_.store(true, std::memory_order_release);
            return;
        }
        slot.count = count;
        slot.lap = lap;
        slot.lap_end = frame + 1 == frames;
        slot.full.store(true, std::memory_order_release);
    }
}

TapePlayer::Batch TapePlayer::next() {
    if (held_ != nullptr) {
        held_->full.store(false, std::memory_order_release);
        held_ = nullptr;
    }
    const std::uint64_t g = taken_;
    Decoder& decoder = *decoders_[g % decoders_.size()];
    Slot& slot = decoder.slots[(g / decoders_.size()) % kSlots];
    if (!slot.full.load(std::memory_order_acquire)) {
        ++waits_;
        while (!slot.full.load(std::memory_order_acquire)) {
            if (failed_.load(std::memory_order_acquire)) {
                return {};
            }
            spin_pause();
        }
    }
    held_ = &slot;
    ++taken_;
    return Batch{
        std::span<const OrderCommand>{slot.commands.data(), static_cast<std::size_t>(slot.count)},
        slot.lap, slot.lap_end};
}

} // namespace oeme::bench::tape
