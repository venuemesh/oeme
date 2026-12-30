// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/gateway/answer_queue.hpp"
#include "oeme/gateway/dispatch.hpp"
#include "oeme/gateway/router.hpp"
#include "oeme/gateway/sessions.hpp"

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace oeme::gateway {

/// The views are valid for the call only.
struct AuthEvent {
    std::string_view what;
    std::uint32_t session = 0;
    std::int64_t account = 0;
    std::string_view address;
    std::string_view reason;
    std::int64_t key = 0;
    std::int64_t suppressed = 0;
};

struct GatewayConfig {
    std::string address = "0.0.0.0";
    std::uint16_t port = 0;
    std::vector<SessionConfig> sessions;
    std::size_t resend_messages = 16'384;
    /// Shared with the standby's replay so both keep the same history.
    std::shared_ptr<Dispatch> dispatch;
    std::size_t history_messages = 4'096;
    std::size_t drop_copy_history = 65'536;
    /// Without core time, orders with an expiry are refused: they would never expire.
    bool expiry = true;
    std::int64_t heartbeat_ms = 1'000;
    std::int64_t idle_timeout_ms = 10'000;
    std::int64_t login_timeout_ms = 5'000;
    std::int64_t first_bytes_ms = 1'000;
    std::size_t waiting_per_address = 16;
    std::size_t send_buffer_kb = 4'096;
    std::size_t answer_queue = 65'536;
    std::size_t answer_spill_limit = 262'144;
    std::size_t batch = 64;
    int cpu = -1;
    /// Busy-poll: lowest latency for a whole CPU.
    bool spin = false;
    bool proxy_protocol = false;
    std::int64_t absent_cancel_ms = 0;
    /// On the gateway's thread.
    std::function<void(const AuthEvent&)> on_auth;
    std::int64_t account_order_rate = 0;
    std::int64_t account_order_burst = 0;
    std::int64_t account_cancel_rate = 0;
    std::int64_t account_cancel_burst = 0;
    std::int64_t busy_percent = 0;
    /// A full session queue pauses reading that session until half drains; nothing is refused.
    std::size_t session_queue = 512;
    std::size_t turn = 16;
};

/// GatewayResult -7001..-7013 at index 1..13.
inline constexpr std::size_t kReasons = 14;

struct GatewayCounters {
    std::uint64_t connections = 0;
    std::uint64_t sessions_logged_in = 0;
    std::uint64_t accepted = 0;
    std::uint64_t logins = 0;
    std::uint64_t logins_refused = 0;
    std::uint64_t commands = 0;
    std::uint64_t refused = 0;
    std::array<std::uint64_t, kReasons> refused_by{};
    std::array<std::uint64_t, kReasons> logins_refused_by{};
    std::uint64_t throttled = 0;
    std::uint64_t state_requests = 0;
    std::uint64_t history_requests = 0;
    std::uint64_t messages = 0;
    std::uint64_t resent = 0;
    std::uint64_t resend_requests = 0;
    std::uint64_t disconnects = 0;
    std::uint64_t dropped_slow = 0;
    std::uint64_t turned_away = 0;
    std::uint64_t proxy_refused = 0;
    std::uint64_t evicted = 0;
    std::uint64_t silent_closed = 0;
    std::uint64_t cancels_on_disconnect = 0;
    std::uint64_t cancels_absent = 0;
    std::uint64_t cancels_unsent = 0;
    std::uint64_t kicked = 0;
    std::uint64_t answers_spilled = 0;
    std::uint64_t answers_aside = 0;
    std::uint64_t answers_behind = 0;
    std::uint64_t send_buffer_bytes = 0;
    std::uint64_t commands_waiting = 0;
    std::uint64_t reads_held = 0;
    std::uint64_t withheld = 0;
};

struct SessionView {
    std::uint32_t id = 0;
    std::int64_t account = 0;
    bool drop_copy = false;
    SessionRole role = SessionRole::TRADE;
    int keys = 1;
    bool cancel_on_disconnect = false;
    bool disabled = false;
    bool connected = false;
    std::string address;
    std::uint64_t next_out_seq = 0;
    std::uint64_t last_client_seq = 0;
};

class CorePort;

/// The core never waits for a client: one that does not read is dropped.
class Gateway {
public:
    explicit Gateway(GatewayConfig config);
    ~Gateway();
    Gateway(const Gateway&) = delete;
    Gateway& operator=(const Gateway&) = delete;

    /// On the results stage's thread; the gateway's own requests come back here, in order.
    void on_result(const core::OrderCommand& cmd, const core::EventPoolView& events);

    [[nodiscard]] Dispatch& dispatch() noexcept { return *dispatch_; }

    bool start(core::PipelinedExchangeCore& core, std::uint64_t epoch, std::string& error);

    /// Waits up to `wait` until the thread submits nothing more (own cancels still go), so the
    /// core's claimed sequence read afterwards covers everything; on timeout the rest are dropped.
    bool stop_taking(std::chrono::milliseconds wait = std::chrono::seconds{1});

    void stop(std::int64_t linger_ms = 1'000);

    [[nodiscard]] std::uint16_t port() const noexcept { return port_.load(); }

    [[nodiscard]] GatewayCounters counters() const noexcept;

    /// Run on the gateway's thread at its next timer round; nothing means not done, nor done later.
    [[nodiscard]] std::optional<std::vector<SessionView>> sessions_now(
        std::chrono::milliseconds wait = std::chrono::seconds{5});
    /// As a drop: cancel-on-disconnect applies.
    [[nodiscard]] std::optional<bool> kick(std::uint32_t session,
                                           std::chrono::milliseconds wait = std::chrono::seconds{
                                               5});
    [[nodiscard]] bool reload(std::vector<SessionConfig> sessions,
                              std::chrono::milliseconds wait = std::chrono::seconds{5});
    void set_timers(std::int64_t heartbeat_ms, std::int64_t idle_timeout_ms) noexcept {
        heartbeat_ms_.store(heartbeat_ms);
        idle_timeout_ms_.store(idle_timeout_ms);
    }
    void set_busy_percent(std::int64_t percent) noexcept { busy_percent_.store(percent); }

    [[nodiscard]] std::string metrics_text() const;

private:
    struct Loop;
    friend class GatewayHarness;

    void answer_state(const core::OrderCommand& cmd, const core::EventPoolView& events);
    void answer_history(const core::OrderCommand& cmd);
    /// A task not yet taken when `wait` runs out is dropped, never run.
    bool in_loop(const std::function<void(Loop&)>& task, std::chrono::milliseconds wait);
    void run_tasks(Loop& loop);

    GatewayConfig config_;
    std::shared_ptr<Dispatch> dispatch_;
    AnswerQueue answers_;
    std::unique_ptr<CorePort> core_port_;
    std::unique_ptr<Loop> loop_;
    std::thread thread_;
    std::atomic<bool> taking_{true};
    /// Set by the gateway's thread once it is not taking and none of its own cancels waits.
    std::atomic<bool> quiet_{false};
    /// Nothing more is submitted: stop_taking's wait ran out, or the gateway stops.
    std::atomic<bool> sealed_{false};
    std::atomic<bool> running_{false};
    std::atomic<std::int64_t> linger_until_{0};
    std::atomic<std::uint16_t> port_{0};
    std::atomic<std::int64_t> heartbeat_ms_;
    std::atomic<std::int64_t> idle_timeout_ms_;
    std::atomic<std::int64_t> busy_percent_;
    std::atomic<std::uint64_t> sessions_configured_;
    struct Task;
    std::mutex tasks_mutex_;
    std::vector<std::shared_ptr<Task>> tasks_; ///< under tasks_mutex_
    std::atomic<bool> has_tasks_{false};
};

} // namespace oeme::gateway
