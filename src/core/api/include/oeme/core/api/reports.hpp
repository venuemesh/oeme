// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/order.hpp"
#include "oeme/core/model/position_record.hpp"
#include "oeme/core/model/state_hash.hpp"
#include "oeme/core/model/user_profile.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <vector>

namespace oeme::core {

enum class ReportType : std::int32_t {
    STATE_HASH = 10001,
    SINGLE_USER_REPORT = 10002,
    TOTAL_CURRENCY_BALANCE = 10003,
    FUTURES_RISK = 10004,
};

/// Risk shard `i` answers in section `i`, matching shard `j` in section `j + 1024`.
inline constexpr std::int32_t kMatchingSectionBase = 1024;

struct ReportQuery {
    ReportType type{};
    std::int64_t uid = 0;
};

[[nodiscard]] std::vector<std::byte> serialize(const ReportQuery& query);
[[nodiscard]] std::optional<ReportQuery> decode_report_query(std::span<const std::byte> payload);

/// Balances, positions, orders, fees, adjustments and suspends must sum to zero per currency.
struct TotalCurrencyBalanceReport {
    std::map<std::int32_t, std::int64_t> account_balances;
    std::map<std::int32_t, std::int64_t> positions_value;
    std::map<std::int32_t, std::int64_t> orders_balances;
    std::map<std::int32_t, std::int64_t> fees;
    std::map<std::int32_t, std::int64_t> adjustments;
    std::map<std::int32_t, std::int64_t> suspends;
    /// Negative is an uncovered loss.
    std::map<std::int32_t, std::int64_t> insurance;
    std::map<std::int32_t, std::int64_t> withdrawal_holds;

    /// Long and short agree only once every shard is merged.
    std::map<std::int32_t, std::int64_t> open_interest_long;
    std::map<std::int32_t, std::int64_t> open_interest_short;

    void merge(const TotalCurrencyBalanceReport& other);

    [[nodiscard]] std::vector<std::int32_t> currencies() const;

    [[nodiscard]] std::int64_t imbalance(std::int32_t currency) const;

    [[nodiscard]] bool identity_holds() const;

    [[nodiscard]] bool open_interest_balances() const;
};

struct SingleUserReport {
    std::int64_t uid = 0;
    bool found = false;
    UserStatus status = UserStatus::ACTIVE;
    std::map<std::int32_t, std::int64_t> balances;
    std::vector<SymbolPositionRecord> positions;

    std::map<std::int32_t, std::vector<Order>> orders;
    std::vector<PendingWithdrawal> withdrawals;

    void merge(const SingleUserReport& other);
};

/// A hint only: the core judges again when a command acts on it.
struct FuturesRiskReport {
    struct Candidate {
        std::int64_t uid = 0;
        std::int32_t symbol = 0;
        std::int32_t currency = 0;
        std::int64_t equity = 0;
        std::int64_t maintenance = 0;
        PositionDirection direction = PositionDirection::EMPTY;
        std::int64_t open_volume = 0;

        friend bool operator==(const Candidate&, const Candidate&) = default;
    };
    /// `score`: profit share of entry notional times leverage, in millionths.
    struct Ranked {
        std::int64_t uid = 0;
        std::int32_t symbol = 0;
        PositionDirection direction = PositionDirection::EMPTY;
        std::int64_t open_volume = 0;
        std::int64_t score = 0;

        friend bool operator==(const Ranked&, const Ranked&) = default;
    };
    static constexpr std::size_t kRankedPerSide = 32;

    std::vector<Candidate> candidates;
    std::vector<Ranked> ranked;
    std::map<std::int32_t, std::int64_t> insurance;
    std::map<std::int32_t, std::int64_t> marks;

    void merge(const FuturesRiskReport& other);
};

/// Keyed by `(moduleId, submoduleType)`.
struct StateHashReport {
    std::map<std::pair<std::int32_t, std::int32_t>, StateHash> hashes;

    void merge(const StateHashReport& other);

    [[nodiscard]] StateHash combined() const;
};

[[nodiscard]] std::vector<std::byte> serialize(const TotalCurrencyBalanceReport& report);
[[nodiscard]] std::optional<TotalCurrencyBalanceReport> deserialize_total_balance(
    std::span<const std::byte> payload);

[[nodiscard]] std::vector<std::byte> serialize(const SingleUserReport& report);
[[nodiscard]] std::optional<SingleUserReport> deserialize_single_user(
    std::span<const std::byte> payload);

[[nodiscard]] std::vector<std::byte> serialize(const FuturesRiskReport& report);
[[nodiscard]] std::optional<FuturesRiskReport> deserialize_futures_risk(
    std::span<const std::byte> payload);

[[nodiscard]] std::vector<std::byte> serialize(const StateHashReport& report);
[[nodiscard]] std::optional<StateHashReport> deserialize_state_hash(
    std::span<const std::byte> payload);

/// Five payload words per BINARY_EVENT node.
void append_binary_events(MatcherEventPool& pool,
                          EventChain& chain,
                          std::int32_t section,
                          std::span<const std::byte> payload);

[[nodiscard]] std::optional<std::map<std::int32_t, std::vector<std::byte>>> collect_report_sections(
    const EventPoolView& pool,
    EventRef head);

} // namespace oeme::core
