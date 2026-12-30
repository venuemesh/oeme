// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/app/lifecycle_log.hpp"

#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::app {

struct FuturesDeskConfig {
    std::chrono::milliseconds interval{1'000};
    bool marks_from_book = true;
    std::int64_t liquidation_band_bps = 500;
    std::int64_t funding_interval_s = 0;
    std::int64_t funding_cap_bps = 75;
};

/// Marks, liquidations, funding and settlement go in as journaled commands, so a replay agrees.
class FuturesDesk {
public:
    using WallClock = std::function<std::int64_t()>;

    struct Counters {
        std::uint64_t rounds = 0;
        std::uint64_t marks = 0;
        std::uint64_t liquidations = 0;
        std::uint64_t deleverages = 0;
        std::uint64_t fundings = 0;
        std::uint64_t settlements = 0;
        std::uint64_t unanswered = 0;
        std::uint64_t candidates = 0;
        std::uint64_t unpriced = 0;
        std::uint64_t seeded = 0;
    };

    [[nodiscard]] static std::int64_t system_time() noexcept;

    FuturesDesk(core::PipelinedExchangeCore& core,
                FuturesDeskConfig config,
                WallClock wall = &system_time);
    ~FuturesDesk();
    FuturesDesk(const FuturesDesk&) = delete;
    FuturesDesk& operator=(const FuturesDesk&) = delete;

    void set_log(LifecycleLog* log) noexcept { log_ = log; }

    void watch(const core::CoreSymbolSpecification& spec);
    void arm();
    /// On the results stage's thread, after `arm`.
    void add(const core::CoreSymbolSpecification& spec);
    [[nodiscard]] bool watching() const noexcept { return !ids_.empty(); }

    /// On the results stage's thread.
    void on_result(const core::OrderCommand& cmd, const core::EventPoolView& events);

    void round();

    void start();
    void stop();
    void set_limits(std::int64_t liquidation_band_bps, std::int64_t funding_cap_bps);

    [[nodiscard]] Counters counters() const;
    [[nodiscard]] std::int64_t mark(std::int32_t symbol) const;
    [[nodiscard]] std::string metrics_text() const;

private:
    struct Symbol {
        core::CoreSymbolSpecification spec;
        std::int64_t bid = 0;
        std::int64_t ask = 0;
        std::int64_t last = 0;
        std::int64_t mark = 0;
        double premium = 0.0;
        std::int64_t samples = 0;
        std::int64_t funded = 0;
        bool settle_sent = false;
        bool settled = false;
        bool unpriced_said = false;
    };

    void submit(core::OrderCommand cmd);
    void marks(std::int64_t now);
    void scan(std::int64_t now);
    void funding(std::int64_t now);
    void expiry(std::int64_t now);

    core::PipelinedExchangeCore& core_;
    FuturesDeskConfig config_;
    WallClock wall_;
    LifecycleLog* log_ = nullptr;

    /// Once armed only the results stage changes it, without the lock; others read it only before
    /// any `add` or after seeing its result.
    std::vector<std::int32_t> ids_;
    std::atomic<bool> armed_{false};

    mutable std::mutex mutex_;
    std::map<std::int32_t, Symbol> symbols_;
    Counters counters_;
    /// A size seen again unchanged is one a liquidation could not close.
    std::map<std::pair<std::int64_t, std::int32_t>, std::int64_t> bankrupt_;

    std::condition_variable wake_;
    std::optional<std::pair<std::int64_t, std::int64_t>> limits_;
    bool stopping_ = false;
    bool stopped_ = false;
    std::thread thread_;
};

} // namespace oeme::app
