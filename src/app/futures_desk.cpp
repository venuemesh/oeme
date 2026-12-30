// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/futures_desk.hpp"

#include "oeme/core/api/reports.hpp"
#include "oeme/core/common/wall_clock.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>

namespace oeme::app {
namespace {

using core::OrderCommand;
using core::OrderCommandType;

[[nodiscard]] std::int64_t book_mark(std::int64_t bid, std::int64_t ask, std::int64_t last) {
    std::vector<std::int64_t> seen;
    for (const std::int64_t price : {bid, ask, last}) {
        if (price > 0) {
            seen.push_back(price);
        }
    }
    std::ranges::sort(seen);
    switch (seen.size()) {
    case 3:
        return seen[1];
    case 2:
        return seen[0] + (seen[1] - seen[0]) / 2;
    case 1:
        return seen[0];
    default:
        return 0;
    }
}

/// A deleveraging trades off the book.
[[nodiscard]] bool trades_on_book(OrderCommandType type) {
    switch (type) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::LIQUIDATE:
        return true;
    default:
        return false;
    }
}

constexpr std::int64_t kNanosPerSecond = 1'000'000'000;
constexpr double kFundingRateOne = 1e8;

} // namespace

std::int64_t FuturesDesk::system_time() noexcept {
    return core::wall_clock_ns(); // held from going back across a promotion
}

FuturesDesk::FuturesDesk(core::PipelinedExchangeCore& core,
                         FuturesDeskConfig config,
                         WallClock wall)
    : core_{core}, config_{config}, wall_{std::move(wall)} {}

FuturesDesk::~FuturesDesk() {
    stop();
}

void FuturesDesk::watch(const core::CoreSymbolSpecification& spec) {
    if (!spec.is_futures() || armed_.load()) {
        return;
    }
    const std::lock_guard lock{mutex_};
    if (symbols_.try_emplace(spec.symbol_id, Symbol{.spec = spec}).second) {
        ids_.insert(std::ranges::upper_bound(ids_, spec.symbol_id), spec.symbol_id);
    }
}

void FuturesDesk::arm() {
    armed_.store(true, std::memory_order_release);
}

void FuturesDesk::add(const core::CoreSymbolSpecification& spec) {
    if (!spec.is_futures() || !armed_.load(std::memory_order_acquire)) {
        return;
    }
    const std::lock_guard lock{mutex_};
    if (symbols_.try_emplace(spec.symbol_id, Symbol{.spec = spec}).second) {
        ids_.insert(std::ranges::upper_bound(ids_, spec.symbol_id), spec.symbol_id);
    }
}

void FuturesDesk::on_result(const OrderCommand& cmd, const core::EventPoolView& events) {
    // Most commands are spot or of no interest: refused before any lock.
    if (!armed_.load(std::memory_order_acquire) || !std::ranges::binary_search(ids_, cmd.symbol)) {
        return;
    }
    const bool took = cmd.result_code == core::CommandResultCode::SUCCESS;
    std::int64_t traded = 0;
    if (trades_on_book(cmd.command)) {
        for (core::EventRef ref = cmd.matcher_event; ref != core::kNoEvent;
             ref = events[ref].next) {
            if (events[ref].event_type == core::MatcherEventType::TRADE) {
                traded = events[ref].price;
            }
        }
    }
    const std::lock_guard lock{mutex_};
    Symbol& symbol = symbols_.at(cmd.symbol);
    if (cmd.market_data != nullptr) {
        symbol.bid = cmd.market_data->best_bid_price().value_or(0);
        symbol.ask = cmd.market_data->best_ask_price().value_or(0);
    }
    if (traded != 0) {
        symbol.last = traded;
    }
    if (cmd.command == OrderCommandType::SET_MARK_PRICE && took) {
        symbol.mark = cmd.price;
        symbol.unpriced_said = false;
    } else if (cmd.command == OrderCommandType::SETTLE_SYMBOL) {
        symbol.settled = symbol.settled || took;
        symbol.settle_sent = false;
    }
}

void FuturesDesk::submit(OrderCommand cmd) {
    cmd.timestamp = wall_();
    static_cast<void>(core_.submit_service(cmd));
}

void FuturesDesk::set_limits(std::int64_t liquidation_band_bps, std::int64_t funding_cap_bps) {
    const std::lock_guard lock{mutex_};
    limits_ = std::pair{liquidation_band_bps, funding_cap_bps};
}

void FuturesDesk::round() {
    {
        const std::lock_guard lock{mutex_};
        if (limits_.has_value()) {
            config_.liquidation_band_bps = limits_->first;
            config_.funding_cap_bps = limits_->second;
            limits_.reset();
        }
    }
    const std::int64_t now = wall_();
    if (config_.marks_from_book) {
        marks(now);
    }
    scan(now);
    funding(now);
    expiry(now);
    const std::lock_guard lock{mutex_};
    ++counters_.rounds;
}

void FuturesDesk::marks(std::int64_t now) {
    std::vector<std::pair<std::int32_t, std::int64_t>> changed;
    {
        const std::lock_guard lock{mutex_};
        for (auto& [id, symbol] : symbols_) {
            const std::int64_t mark = book_mark(symbol.bid, symbol.ask, symbol.last);
            if (!symbol.settled && mark > 0 && mark != symbol.mark) {
                changed.emplace_back(id, mark);
                // Taken as sent, so the next round does not send it again before it is seen.
                symbol.mark = mark;
            }
        }
        counters_.marks += changed.size();
    }
    static_cast<void>(now);
    for (const auto& [id, mark] : changed) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.symbol = id;
        cmd.price = mark;
        submit(cmd);
    }
}

void FuturesDesk::scan(std::int64_t now) {
    static_cast<void>(now);
    const std::optional<core::FuturesRiskReport> report = core_.futures_risk_report();
    std::vector<OrderCommand> out;
    std::vector<std::int32_t> unpriced;
    std::unique_lock lock{mutex_};
    if (!report.has_value()) {
        ++counters_.unanswered;
        return;
    }
    // Only an unknown mark is seeded from the report: a known one may be sent and not yet seen.
    for (const auto& [id, mark] : report->marks) {
        const auto found = symbols_.find(id);
        if (found != symbols_.end() && found->second.mark <= 0 && mark > 0) {
            found->second.mark = mark;
            found->second.unpriced_said = false;
            ++counters_.seeded;
        }
    }
    counters_.candidates = report->candidates.size();
    std::map<std::pair<std::int64_t, std::int32_t>, std::int64_t> bankrupt;
    for (const core::FuturesRiskReport::Candidate& candidate : report->candidates) {
        const auto found = symbols_.find(candidate.symbol);
        if (found == symbols_.end() || found->second.settled) {
            continue;
        }
        Symbol& symbol = found->second;
        const auto key = std::pair{candidate.uid, candidate.symbol};
        const bool is_long = candidate.direction == core::PositionDirection::LONG;
        if (candidate.equity < 0) {
            bankrupt[key] = candidate.open_volume;
            const auto before = bankrupt_.find(key);
            const bool stuck = before != bankrupt_.end() && before->second == candidate.open_volume;
            const auto fund = report->insurance.find(candidate.currency);
            const bool spent = fund != report->insurance.end() && fund->second < 0;
            if (stuck || spent) {
                const core::PositionDirection opposite =
                    is_long ? core::PositionDirection::SHORT : core::PositionDirection::LONG;
                const auto ranked = std::ranges::find_if(report->ranked, [&](const auto& r) {
                    return r.symbol == candidate.symbol && r.direction == opposite
                           && r.uid != candidate.uid;
                });
                if (ranked != report->ranked.end()) {
                    OrderCommand& cmd = out.emplace_back();
                    cmd.command = OrderCommandType::DELEVERAGE;
                    cmd.uid = candidate.uid;
                    cmd.symbol = candidate.symbol;
                    cmd.order_id = ranked->uid;
                    ++counters_.deleverages;
                    continue;
                }
            }
        }
        // With a band and no mark, no liquidation rather than one at any price into a thin book.
        if (config_.liquidation_band_bps != 0 && symbol.mark <= 0) {
            // Not tried, so not stuck: seen again unchanged, it is no reason to deleverage.
            bankrupt.erase(key);
            ++counters_.unpriced;
            if (!symbol.unpriced_said) {
                symbol.unpriced_said = true;
                unpriced.push_back(candidate.symbol);
            }
            continue;
        }
        std::int64_t worst = 0;
        if (config_.liquidation_band_bps != 0) {
            const double band = static_cast<double>(config_.liquidation_band_bps) / 10'000.0;
            const double price =
                static_cast<double>(symbol.mark) * (is_long ? 1.0 - band : 1.0 + band);
            worst = std::max<std::int64_t>(
                1, static_cast<std::int64_t>(is_long ? std::floor(price) : std::ceil(price)));
        }
        OrderCommand& cmd = out.emplace_back();
        cmd.command = OrderCommandType::LIQUIDATE;
        cmd.uid = candidate.uid;
        cmd.symbol = candidate.symbol;
        cmd.price = worst;
        ++counters_.liquidations;
    }
    bankrupt_ = std::move(bankrupt);
    // Sent without the lock: a full ring waits for the results stage, which takes it.
    lock.unlock();
    if (log_ != nullptr) {
        for (const std::int32_t id : unpriced) {
            log_->event("futures_liquidation_unpriced",
                        {{"symbol", static_cast<std::int64_t>(id)},
                         {"band_bps", config_.liquidation_band_bps}});
        }
    }
    for (OrderCommand& cmd : out) {
        submit(cmd);
    }
}

void FuturesDesk::funding(std::int64_t now) {
    std::vector<OrderCommand> out;
    {
        const std::lock_guard lock{mutex_};
        for (auto& [id, symbol] : symbols_) {
            if (!config_.marks_from_book && symbol.mark > 0 && symbol.bid > 0 && symbol.ask > 0) {
                const double middle =
                    (static_cast<double>(symbol.bid) + static_cast<double>(symbol.ask)) / 2.0;
                symbol.premium +=
                    (middle - static_cast<double>(symbol.mark)) / static_cast<double>(symbol.mark);
                ++symbol.samples;
            }
            if (config_.funding_interval_s == 0 || config_.marks_from_book || symbol.settled) {
                continue;
            }
            const std::int64_t period = now / (config_.funding_interval_s * kNanosPerSecond);
            if (symbol.funded == 0) {
                symbol.funded = period; // the first period is only measured
                continue;
            }
            if (period <= symbol.funded) {
                continue;
            }
            if (symbol.samples > 0) {
                const double cap = static_cast<double>(config_.funding_cap_bps) / 10'000.0;
                const double rate =
                    std::clamp(symbol.premium / static_cast<double>(symbol.samples), -cap, cap);
                OrderCommand& cmd = out.emplace_back();
                cmd.command = OrderCommandType::FUNDING;
                cmd.symbol = id;
                cmd.price = static_cast<std::int64_t>(std::llround(rate * kFundingRateOne));
                // Numbered by period: a new primary's desk sends the same; the core takes it once.
                cmd.order_id = period;
                ++counters_.fundings;
            }
            symbol.funded = period;
            symbol.premium = 0.0;
            symbol.samples = 0;
        }
    }
    for (OrderCommand& cmd : out) {
        submit(cmd);
    }
}

void FuturesDesk::expiry(std::int64_t now) {
    std::vector<OrderCommand> out;
    {
        const std::lock_guard lock{mutex_};
        for (auto& [id, symbol] : symbols_) {
            const std::int64_t expiry = symbol.spec.expiry_time;
            if (expiry == 0 || now < expiry || symbol.settled || symbol.settle_sent
                || symbol.mark <= 0) {
                continue;
            }
            OrderCommand& cmd = out.emplace_back();
            cmd.command = OrderCommandType::SETTLE_SYMBOL;
            cmd.symbol = id;
            cmd.price = symbol.mark;
            symbol.settle_sent = true;
            ++counters_.settlements;
        }
    }
    for (OrderCommand& cmd : out) {
        submit(cmd);
    }
}

void FuturesDesk::start() {
    {
        const std::lock_guard lock{mutex_};
        // Not after `stop`: the results stage may start it after the node's stop has stopped it.
        if (thread_.joinable() || symbols_.empty() || stopped_) {
            return;
        }
        stopping_ = false;
        thread_ = std::thread{[this] {
            std::unique_lock held{mutex_};
            while (!stopping_) {
                held.unlock();
                round();
                held.lock();
                wake_.wait_for(held, config_.interval, [this] { return stopping_; });
            }
        }};
    }
    if (log_ != nullptr) {
        log_->event("futures_desk", {{"interval_ms", config_.interval.count()},
                                     {"mark_source", config_.marks_from_book ? "BOOK" : "ADMIN"}});
    }
}

void FuturesDesk::stop() {
    std::thread thread;
    {
        const std::lock_guard lock{mutex_};
        stopping_ = true;
        stopped_ = true;
        thread = std::move(thread_);
    }
    wake_.notify_all();
    if (thread.joinable()) {
        thread.join();
    }
}

std::int64_t FuturesDesk::mark(std::int32_t symbol) const {
    const std::lock_guard lock{mutex_};
    const auto found = symbols_.find(symbol);
    return found == symbols_.end() ? 0 : found->second.mark;
}

FuturesDesk::Counters FuturesDesk::counters() const {
    const std::lock_guard lock{mutex_};
    return counters_;
}

std::string FuturesDesk::metrics_text() const {
    {
        const std::lock_guard lock{mutex_};
        if (symbols_.empty()) {
            return {};
        }
    }
    const Counters c = counters();
    std::string out;
    const auto line = [&out](const char* name, const char* type, const char* help,
                             std::uint64_t value) {
        out += std::string{"# HELP oeme_futures_"} + name + ' ' + help + '\n';
        out += std::string{"# TYPE oeme_futures_"} + name + ' ' + type + '\n';
        out += std::string{"oeme_futures_"} + name + ' ' + std::to_string(value) + '\n';
    };
    line("rounds_total", "counter", "Rounds of the futures desk.", c.rounds);
    line("marks_sent_total", "counter", "Marks the desk sent.", c.marks);
    line("liquidations_sent_total", "counter", "Liquidations the desk sent.", c.liquidations);
    line("deleverages_sent_total", "counter", "Deleveragings the desk sent.", c.deleverages);
    line("fundings_sent_total", "counter", "Fundings the desk sent.", c.fundings);
    line("settlements_sent_total", "counter", "Final settlements the desk sent.", c.settlements);
    line("reports_unanswered_total", "counter", "Rounds whose risk report the core did not answer.",
         c.unanswered);
    line("candidates", "gauge", "Positions of accounts below maintenance at the last scan.",
         c.candidates);
    line("liquidations_unpriced_total", "counter",
         "Liquidations not sent: a band is set and the symbol's mark is not known.", c.unpriced);
    line("marks_seeded_total", "counter", "Marks the desk took from the core's report.", c.seeded);
    return out;
}

} // namespace oeme::app
