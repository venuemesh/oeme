// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/core/book/order_book.hpp"
#include "oeme/core/marketdata/market_data_engine.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/gateway/trade_history.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace oeme::gateway {

struct FeedConfig {
    std::string address = "0.0.0.0";
    std::uint16_t port = 0;
    /// A command takes 152 bytes of it, each of its events 64.
    std::size_t queue_bytes = std::size_t{64} << 20;
    std::size_t send_buffer_kb = 16'384;
    std::uint16_t max_depth = 50;
    std::int64_t heartbeat_ms = 1'000;
    std::size_t connections_per_address = 64;
    std::int64_t subscribe_timeout_ms = 5'000;
    int cpu = -1;
    bool proxy_protocol = false;
    std::uint64_t epoch = 0;
    std::int64_t started = 0;
    /// Written by the feed thread.
    std::shared_ptr<TradeHistory> trades{};
    std::size_t max_subscribers = 0;
    std::size_t buffer_budget_bytes = 0;
    /// Nonzero costs following each symbol's levels to `max_depth` on every command.
    std::size_t retransmit_batches = 0;
    std::int64_t stats_ms = 1'000;
    std::size_t conflate_bytes = std::size_t{1} << 20;
};

struct FeedCounters {
    std::uint64_t subscribers = 0;
    std::uint64_t subscriptions = 0;
    std::uint64_t commands = 0;
    std::uint64_t messages = 0;
    std::uint64_t batches = 0;
    std::uint64_t snapshots = 0;
    std::uint64_t bytes = 0;
    std::uint64_t subscribes_rejected = 0;
    std::uint64_t dropped_slow = 0;
    std::uint64_t turned_away = 0;
    std::uint64_t proxy_refused = 0;
    std::uint64_t queue_waits = 0;
    std::uint64_t chains_split = 0;
    std::uint64_t chains_lost = 0;
    std::uint64_t replays = 0;
    std::uint64_t refused_full = 0;
    std::uint64_t refused_budget = 0;
    std::uint64_t buffered_bytes = 0;
    std::uint64_t retransmits = 0;
    std::uint64_t conflated = 0;
    std::uint64_t statistics = 0;
};

void seed(core::MarketDataEngine& engine, const core::OrderBook& book);

/// A full queue blocks the results stage, since the engine must see every command; slow
/// subscribers are dropped instead.
class Feed {
public:
    explicit Feed(FeedConfig config);
    ~Feed();
    Feed(const Feed&) = delete;
    Feed& operator=(const Feed&) = delete;

    /// Before `start`, on a core with nothing in flight.
    void follow(const std::vector<const core::OrderBook*>& books);

    /// On the results stage's thread; waits while the queue is full.
    void on_result(const core::OrderCommand& cmd, const core::EventPoolView& events);

    /// On the results stage's thread, after the core registered the symbol, before its results.
    void add_symbol(const core::CoreSymbolSpecification& spec);

    bool start(std::string& error);

    void stop();

    [[nodiscard]] std::uint16_t port() const noexcept { return port_.load(); }
    [[nodiscard]] FeedCounters counters() const noexcept;
    [[nodiscard]] std::string metrics_text() const;

private:
    struct Queue;
    struct Loop;

    FeedConfig config_;
    std::unique_ptr<Queue> queue_;
    std::unique_ptr<Loop> loop_;
    std::thread thread_;
    std::atomic<bool> running_{false};
    std::atomic<std::uint16_t> port_{0};
};

} // namespace oeme::gateway
