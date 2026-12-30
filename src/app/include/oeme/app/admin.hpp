// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/app/lifecycle_log.hpp"

#include "oeme/core/model/order_command.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "oeme/wire/admin.hpp"

#include <sys/types.h>

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace oeme::app {

struct Operator {
    std::uint32_t id = 0;
    std::string name;
};

struct OperatorsFile {
    std::map<std::int64_t, Operator> by_uid;
    std::vector<std::string> errors;
};

/// Lines `uid operator_id [name]`, `#` comments; a uid or id twice, or no one listed, is an error.
[[nodiscard]] OperatorsFile parse_operators(std::string_view text);
/// Refused if writable by group or others: they could choose the operators.
[[nodiscard]] OperatorsFile read_operators(const std::string& path);

/// In the order of the `action` label of `oeme_admin_money_actions_total`.
inline constexpr std::array<std::string_view, 7> kMoneyActions{
    "adjust_balance",  "pay_insurance",     "withdraw_hold", "withdraw_settle",
    "withdraw_cancel", "set_account_class", "kill"};

class AdminServer {
public:
    using Snapshot = std::function<std::pair<std::int32_t, std::string>()>;

    AdminServer(std::string path,
                core::PipelinedExchangeCore& core,
                LifecycleLog& log,
                Snapshot snapshot);
    ~AdminServer();

    using Action = std::function<std::pair<std::int32_t, std::string>(const wire::AdminRequest&,
                                                                      std::string_view)>;
    void on(wire::AdminAction action, Action handler);
    AdminServer(const AdminServer&) = delete;
    AdminServer& operator=(const AdminServer&) = delete;

    void set_adjust_limit(std::int64_t limit) noexcept { adjust_limit_.store(limit); }

    /// Bounds a connection's next request and an answer's wait for room; past either, it is closed.
    void set_client_timeout(std::chrono::milliseconds timeout) noexcept {
        client_timeout_ms_.store(timeout.count());
    }

    static constexpr std::size_t kMostAnswer = 64 * wire::kMaxAdminText;
    static constexpr std::size_t kMostClients = 16;

    void set_socket_group(std::string group) { socket_group_ = std::move(group); }
    /// Never called: anyone reaching the socket is taken, journaling the request's `operator_id`.
    void set_operators(std::map<std::int64_t, Operator> by_uid) { operators_ = std::move(by_uid); }

    bool start(std::string& error);
    void stop();

    [[nodiscard]] std::string metrics_text() const;

    [[nodiscard]] static bool owns(const core::OrderCommand& cmd) noexcept {
        // A gateway's state request has a cookie below 0 as well, but a session's number.
        return cmd.user_cookie < 0 && cmd.session_id == 0;
    }
    /// Called on the results stage's thread.
    void on_result(const core::OrderCommand& cmd);

    /// Given up on, but in the sequence: it may still apply.
    struct Unanswered {
        std::size_t index = 0;
        std::int64_t sequence = -1;
        bool applies = true;
        std::int32_t ticket = 0;
    };

    [[nodiscard]] std::vector<std::int32_t> run_commands(
        const std::vector<core::OrderCommand>& commands,
        std::optional<Unanswered>* unanswered = nullptr);

    [[nodiscard]] static std::vector<core::OrderCommand> commands_of(
        const wire::AdminRequest& request,
        std::int64_t timestamp);

    [[nodiscard]] static std::string totals_text(const core::TotalCurrencyBalanceReport& report);
    [[nodiscard]] static std::string account_text(const core::SingleUserReport& report);

private:
    struct Client {
        std::vector<std::byte> in;
        std::int64_t uid = -1;
        pid_t pid = 0;
        std::chrono::steady_clock::time_point since{};
        std::optional<Operator> who;
    };

    void log(const Client& client,
             const wire::AdminRequest& request,
             std::string_view text,
             std::int32_t result);
    std::optional<std::pair<std::int32_t, std::string>> admit(const Client& client,
                                                              const wire::AdminRequest& request);
    void count(const wire::AdminRequest& request, std::int32_t result) noexcept;
    void stamp(core::OrderCommand& cmd) const noexcept;
    std::pair<std::int32_t, std::string> balance(std::int64_t uid);
    void run();
    void accept_client();
    void drop_overdue_clients();
    bool send_answer(int fd, std::uint64_t request, std::int32_t result, std::string_view text);
    bool send_all(int fd,
                  std::span<const std::byte> bytes,
                  std::chrono::steady_clock::time_point deadline) const;
    std::pair<std::int32_t, std::string> handle(const wire::AdminRequest& request,
                                                std::string_view text);
    std::int64_t submit(core::OrderCommand& cmd);
    std::int32_t await(std::int32_t cookie, std::chrono::milliseconds wait);
    std::optional<std::int32_t> await_until(std::int32_t cookie,
                                            std::chrono::steady_clock::time_point deadline);
    void keep_ticket(std::int32_t cookie);
    std::pair<std::int32_t, std::string> submit_only(const wire::AdminRequest& request);
    std::pair<std::int32_t, std::string> await_ticket(const wire::AdminRequest& request);
    std::int32_t submit_and_wait(const core::OrderCommand& cmd);
    [[nodiscard]] std::int32_t next_cookie() noexcept {
        return -static_cast<std::int32_t>(++next_cookie_ & 0x3FFF'FFFFU) - 1;
    }

    std::string path_;
    core::PipelinedExchangeCore* core_;
    LifecycleLog* log_;
    Snapshot snapshot_;
    std::map<wire::AdminAction, Action> actions_;
    int listen_fd_ = -1;
    std::thread thread_;
    std::atomic<bool> running_{false};
    std::atomic<std::int64_t> adjust_limit_{0};
    std::atomic<std::int64_t> client_timeout_ms_{10'000};
    std::string socket_group_;
    std::optional<std::map<std::int64_t, Operator>> operators_;
    /// The run thread's own.
    std::uint32_t operator_ = 0;
    std::array<std::atomic<std::uint64_t>, kMoneyActions.size()> money_{};
    /// Seeded from wall-clock ms: a restarted node must not reuse a cookie of a dropped transfer.
    std::uint32_t next_cookie_ = 0;
    std::mutex mutex_;
    std::condition_variable answered_;
    std::map<std::int32_t, std::int32_t> results_;
    /// The run thread's own.
    std::set<std::int32_t> tickets_;
    std::map<int, Client> clients_; ///< the run thread's own
};

} // namespace oeme::app
