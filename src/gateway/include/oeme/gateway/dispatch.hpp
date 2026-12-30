// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/gateway/router.hpp"
#include "oeme/gateway/sessions.hpp"

#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/persistence/journal.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

namespace oeme::gateway {

[[nodiscard]] std::int64_t account_of(const Answer& answer) noexcept;

/// Journaled commands only, so a standby holds the same history for a client after failover.
class History {
public:
    History(std::size_t per_session, std::size_t per_drop_copy);

    void record(const Answer& answer, std::int64_t time, bool drop_copy);

    template <class Fn>
    std::size_t since(std::uint32_t session,
                      std::int64_t since,
                      std::int64_t& newest,
                      Fn&& fn) const;

    [[nodiscard]] std::size_t held(std::uint32_t session) const noexcept;
    [[nodiscard]] std::size_t held() const noexcept { return held_; }

    /// Needed beside a stop snapshot, which leaves no journal to rebuild from. Atomic replace.
    [[nodiscard]] bool save(const std::string& path,
                            std::uint64_t epoch,
                            std::int64_t snapshot) const;
    bool load(const std::string& path, std::uint64_t epoch, std::int64_t snapshot);

private:
    struct Ring {
        std::vector<Answer> answers;
        std::vector<std::int64_t> times;
        std::uint64_t next = 0;
        bool drop_copy = false;
    };

    std::size_t per_session_;
    std::size_t per_drop_copy_;
    std::size_t held_ = 0;
    std::unordered_map<std::uint32_t, Ring> rings_;
};

template <class Fn>
std::size_t History::since(std::uint32_t session,
                           std::int64_t since,
                           std::int64_t& newest,
                           Fn&& fn) const {
    const auto found = rings_.find(session);
    if (found == rings_.end()) {
        return 0;
    }
    const Ring& ring = found->second;
    const std::size_t size = ring.answers.size();
    const std::uint64_t first = ring.next > size ? ring.next - size : 0;
    std::size_t sent = 0;
    for (std::uint64_t i = first; i < ring.next; ++i) {
        const std::size_t at = i % size;
        // More than one clock stamps commands, so times are not monotonic: scan the whole ring.
        if (ring.times[at] >= since) {
            if constexpr (std::is_same_v<std::invoke_result_t<Fn&, const Answer&>, bool>) {
                if (!fn(ring.answers[at])) {
                    continue;
                }
            } else {
                fn(ring.answers[at]);
            }
            newest = std::max(newest, ring.times[at]);
            ++sent;
        }
    }
    return sent;
}

/// R1 wrote the currency, amount, balance after and holds after into the command.
[[nodiscard]] inline std::optional<wire::FundsMovement> funds_movement_of(
    const core::OrderCommand& cmd) noexcept {
    if (cmd.result_code != core::CommandResultCode::SUCCESS) {
        return std::nullopt;
    }
    wire::FundsKind kind = wire::FundsKind::DEPOSIT;
    switch (cmd.command) {
    case core::OrderCommandType::BALANCE_ADJUSTMENT:
        if (core::to_code(cmd.order_type)
            != core::to_code(core::BalanceAdjustmentType::ADJUSTMENT)) {
            return std::nullopt;
        }
        break;
    case core::OrderCommandType::WITHDRAW_HOLD:
        kind = wire::FundsKind::WITHDRAWAL_HELD;
        break;
    case core::OrderCommandType::WITHDRAW_SETTLE:
        kind = wire::FundsKind::WITHDRAWAL_SETTLED;
        break;
    case core::OrderCommandType::WITHDRAW_CANCEL:
        kind = wire::FundsKind::WITHDRAWAL_CANCELLED;
        break;
    default:
        return std::nullopt;
    }
    return wire::FundsMovement{.currency = cmd.symbol,
                               .transaction = cmd.order_id,
                               .amount = cmd.price,
                               .balance = cmd.size,
                               .held = cmd.reserve_bid_price,
                               .kind = kind,
                               .time = cmd.timestamp,
                               .account = cmd.uid};
}

/// Single-threaded: the results stage, or the replay.
class Dispatch {
public:
    Dispatch(const std::vector<SessionConfig>& sessions,
             std::size_t history_messages,
             std::size_t drop_copy_history);

    void set_fees(FeeTable fees) { fees_ = std::move(fees); }
    using SpecSource = std::function<const core::CoreSymbolSpecification*(std::int32_t)>;
    void set_spec_source(SpecSource source) { spec_source_ = std::move(source); }
    [[nodiscard]] const FeeTable& fees() const noexcept { return fees_; }

    template <class Sink>
    void dispatch(const core::OrderCommand& cmd, const core::EventPoolView& events, Sink&& sink);

    /// Any thread; applies from the next dispatch. Removed sessions stay: their history is kept.
    void add_sessions(const std::vector<SessionConfig>& sessions);

    [[nodiscard]] const SessionSet& sessions() const noexcept { return sessions_; }
    /// Dispatching thread only; a reassigned session id still names the old account's orders.
    [[nodiscard]] bool owns(std::uint32_t session, const Answer& answer);
    [[nodiscard]] bool is_drop_copy(std::uint32_t session) const noexcept {
        return drop_copy_set_.contains(session);
    }
    [[nodiscard]] History& history() noexcept { return history_; }
    [[nodiscard]] const History& history() const noexcept { return history_; }

private:
    struct DropCopy {
        std::uint32_t session = 0;
        std::int64_t account = 0;
    };
    struct Owner {
        std::int64_t account = 0;
        bool every = false;
    };

    void learn_fees(std::int32_t symbol);
    void take_added();

    SessionSet sessions_;
    std::unordered_map<std::int64_t, std::vector<std::uint32_t>> account_sessions_;
    SessionSet drop_copy_set_;
    std::vector<DropCopy> drop_copies_;
    std::unordered_map<std::uint32_t, Owner> owners_;
    FeeTable fees_;
    SpecSource spec_source_;
    History history_;
    std::mutex adding_mutex_;
    std::vector<SessionConfig> adding_; ///< under adding_mutex_
    std::atomic<bool> adding_now_{false};
};

template <class Sink>
void Dispatch::dispatch(const core::OrderCommand& cmd,
                        const core::EventPoolView& events,
                        Sink&& sink) {
    // Duplicates (NOPs) and queries are not journaled, so they stay out of the history.
    if (adding_now_.load(std::memory_order_acquire)) [[unlikely]] {
        take_added();
    }
    const bool keep = core::is_journaled(cmd.command);
    if (spec_source_ && cmd.matcher_event != core::kNoEvent && fees_.find(cmd.symbol) == nullptr) {
        learn_fees(cmd.symbol);
    }
    const auto deliver = [&](const Answer& answer) {
        if (sessions_.contains(answer.session)) {
            if (keep) {
                history_.record(answer, cmd.timestamp, false);
            }
            sink(answer);
        }
        if (drop_copies_.empty()) {
            return;
        }
        const std::int64_t account = account_of(answer);
        for (const DropCopy& copy : drop_copies_) {
            if (copy.account != 0 && copy.account != account) {
                continue;
            }
            Answer copied = answer;
            copied.session = copy.session;
            if (keep) {
                history_.record(copied, cmd.timestamp, true);
            }
            sink(static_cast<const Answer&>(copied));
        }
    };
    route(cmd, events, fees_, deliver);
    if (core::is_funds_movement(cmd.command)) [[unlikely]] {
        const std::optional<wire::FundsMovement> message = funds_movement_of(cmd);
        if (!message.has_value()) {
            return;
        }
        Answer answer;
        answer.length = static_cast<std::uint32_t>(wire::put(answer.frame.data(), *message));
        if (const auto found = account_sessions_.find(cmd.uid); found != account_sessions_.end()) {
            for (const std::uint32_t session : found->second) {
                if (!sessions_.contains(session)) {
                    continue;
                }
                answer.session = session;
                if (keep) {
                    history_.record(answer, cmd.timestamp, false);
                }
                sink(static_cast<const Answer&>(answer));
            }
        }
        for (const DropCopy& copy : drop_copies_) {
            if (copy.account != 0 && copy.account != cmd.uid) {
                continue;
            }
            answer.session = copy.session;
            if (keep) {
                history_.record(answer, cmd.timestamp, true);
            }
            sink(static_cast<const Answer&>(answer));
        }
    }
}

} // namespace oeme::gateway
