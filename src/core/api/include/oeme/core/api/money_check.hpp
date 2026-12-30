// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/api/reports.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace oeme::core {

struct MoneyState {
    TotalCurrencyBalanceReport totals;
    std::map<std::int64_t, SingleUserReport> accounts;
};

template <class Core>
[[nodiscard]] std::optional<MoneyState> money_state(Core& core,
                                                    std::span<const std::int64_t> uids) {
    MoneyState state;
    std::optional<TotalCurrencyBalanceReport> totals = core.total_balance_report();
    if (!totals.has_value()) {
        return std::nullopt;
    }
    state.totals = std::move(*totals);
    for (const std::int64_t uid : uids) {
        std::optional<SingleUserReport> account = core.single_user_report(uid);
        if (!account.has_value()) {
            return std::nullopt;
        }
        state.accounts.emplace(uid, std::move(*account));
    }
    return state;
}

/// Assumes risk processing on; exact sums need every touched account followed.
class MoneyCheck {
public:
    using SpecOf = std::function<const CoreSymbolSpecification*(std::int32_t symbol)>;

    MoneyCheck(SpecOf specs, bool every_account);

    void start(MoneyState state);

    [[nodiscard]] std::optional<std::string> check(const OrderCommand& cmd,
                                                   const EventPoolView& events,
                                                   MoneyState after);

    [[nodiscard]] std::optional<std::string> check_state(const MoneyState& state) const;

    [[nodiscard]] static std::optional<std::string> check_totals(
        const TotalCurrencyBalanceReport& totals);

private:
    [[nodiscard]] std::optional<std::string> check_ledgers(const OrderCommand& cmd,
                                                           bool traded,
                                                           const MoneyState& after) const;
    [[nodiscard]] std::optional<std::string> check_withdrawals(const OrderCommand& cmd,
                                                               const MoneyState& after);
    [[nodiscard]] std::optional<std::string> check_accounts(const OrderCommand& cmd,
                                                            const EventPoolView& events,
                                                            const MoneyState& after,
                                                            bool& traded);
    [[nodiscard]] std::optional<std::string> check_closed_accounts(const OrderCommand& cmd,
                                                                   const MoneyState& after) const;

    SpecOf specs_;
    bool every_account_;
    MoneyState before_;
    std::map<std::pair<std::int64_t, std::int64_t>, PendingWithdrawal> holds_;
    /// Only accounts that ever had a position may go below zero.
    std::set<std::int64_t> had_positions_;
};

} // namespace oeme::core
