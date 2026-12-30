// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/money_check.hpp"

#include <algorithm>
#include <climits>
#include <initializer_list>
#include <string>

namespace oeme::core {
namespace {

// Sums of many amounts, each up to the full 64 bits a fuzzer may send.
__extension__ typedef __int128 Wide;

using Key = std::pair<std::int64_t, std::int32_t>; ///< account, currency

std::string text(Wide value) {
    if (value == 0) {
        return "0";
    }
    const bool negative = value < 0;
    std::string digits;
    while (value != 0) {
        const auto digit = static_cast<int>(value % 10);
        digits.push_back(static_cast<char>('0' + (digit < 0 ? -digit : digit)));
        value /= 10;
    }
    if (negative) {
        digits.push_back('-');
    }
    std::ranges::reverse(digits);
    return digits;
}

std::string account_text(const Key& key) {
    return "account " + std::to_string(key.first) + " currency " + std::to_string(key.second);
}

Wide value_in(const std::map<std::int32_t, std::int64_t>& values, std::int32_t key) {
    const auto found = values.find(key);
    return found == values.end() ? 0 : found->second;
}

Wide order_hold(const Order& order, const CoreSymbolSpecification& spec, std::int32_t& currency) {
    const Wide remaining = order.remaining();
    if (order.action == OrderAction::ASK) {
        currency = spec.base_currency;
        return remaining * spec.base_scale_k;
    }
    // The fee as held: at the reserve price, before a class's discount.
    currency = spec.quote_currency;
    return remaining
           * (Wide{order.reserve_bid_price} * spec.quote_scale_k
              + spec.taker_fee_at(order.reserve_bid_price));
}

std::map<Key, Wide> account_totals(const MoneyState& state, const MoneyCheck::SpecOf& specs) {
    std::map<Key, Wide> totals;
    for (const auto& [uid, account] : state.accounts) {
        for (const auto& [currency, amount] : account.balances) {
            totals[{uid, currency}] += amount;
        }
        for (const PendingWithdrawal& hold : account.withdrawals) {
            totals[{uid, hold.currency}] += hold.amount;
        }
        for (const auto& [symbol, orders] : account.orders) {
            const CoreSymbolSpecification* spec = specs(symbol);
            if (spec == nullptr || !spec->is_spot()) {
                continue; // a futures order holds exposure, not money
            }
            for (const Order& order : orders) {
                std::int32_t currency = 0;
                const Wide hold = order_hold(order, *spec, currency);
                totals[{uid, currency}] += hold;
            }
        }
        for (const SymbolPositionRecord& position : account.positions) {
            totals[{uid, position.currency}] += position.profit;
        }
    }
    return totals;
}

std::map<std::int64_t, std::int64_t> holders(const MoneyState& state, std::int32_t symbol) {
    std::map<std::int64_t, std::int64_t> out;
    for (const auto& [uid, account] : state.accounts) {
        for (const SymbolPositionRecord& position : account.positions) {
            if (position.symbol == symbol) {
                out[uid] = position.signed_open_volume();
            }
        }
    }
    return out;
}

bool success(const OrderCommand& cmd) noexcept {
    return cmd.result_code == CommandResultCode::SUCCESS;
}

std::optional<BalanceAdjustmentType> adjustment_type(const OrderCommand& cmd) noexcept {
    return from_code<BalanceAdjustmentType>(to_code(cmd.order_type));
}

} // namespace

MoneyCheck::MoneyCheck(SpecOf specs, bool every_account)
    : specs_{std::move(specs)}, every_account_{every_account} {}

void MoneyCheck::start(MoneyState state) {
    before_ = std::move(state);
    holds_.clear();
    had_positions_.clear();
    for (const auto& [uid, account] : before_.accounts) {
        for (const PendingWithdrawal& hold : account.withdrawals) {
            holds_[{uid, hold.id}] = hold;
        }
        if (!account.positions.empty()) {
            had_positions_.insert(uid);
        }
    }
}

std::optional<std::string> MoneyCheck::check_totals(const TotalCurrencyBalanceReport& totals) {
    if (!totals.identity_holds()) {
        return "the balance identity does not hold";
    }
    if (!totals.open_interest_balances()) {
        return "long and short open interest differ";
    }
    for (const auto& [currency, amount] : totals.withdrawal_holds) {
        if (amount < 0) {
            return "currency " + std::to_string(currency) + ": the withdrawal holds are negative";
        }
    }
    for (const auto& [currency, amount] : totals.orders_balances) {
        if (amount < 0) {
            return "currency " + std::to_string(currency) + ": the order holds are negative";
        }
    }
    return std::nullopt;
}

std::optional<std::string> MoneyCheck::check_state(const MoneyState& state) const {
    if (std::optional<std::string> broken = check_totals(state.totals)) {
        return broken;
    }
    std::map<std::int32_t, Wide> withdrawals;
    std::map<std::int32_t, Wide> orders;
    for (const auto& [uid, account] : state.accounts) {
        const std::string who = "account " + std::to_string(uid);
        std::int64_t previous = 0;
        for (const PendingWithdrawal& hold : account.withdrawals) {
            if (hold.amount <= 0) {
                return who + ": a withdrawal hold is not positive";
            }
            if (hold.id <= previous) {
                return who + ": two withdrawal holds share an id";
            }
            previous = hold.id;
            withdrawals[hold.currency] += hold.amount;
        }
        for (const auto& [symbol, list] : account.orders) {
            const CoreSymbolSpecification* spec = specs_(symbol);
            for (const Order& order : list) {
                if (order.filled < 0 || order.remaining() < 0) {
                    return who + ": an order has filled more than its size";
                }
                if (spec == nullptr || !spec->is_spot()) {
                    continue;
                }
                std::int32_t currency = 0;
                const Wide hold = order_hold(order, *spec, currency);
                if (hold < 0) {
                    return who + ": an order holds a negative amount";
                }
                orders[currency] += hold;
            }
        }
        if (!had_positions_.contains(uid) && account.positions.empty()) {
            for (const auto& [currency, amount] : account.balances) {
                if (amount < 0) {
                    return who + " never held a position, yet its balance in "
                           + std::to_string(currency) + " is " + std::to_string(amount);
                }
            }
        }
    }
    const auto compare = [this](const std::map<std::int32_t, Wide>& accounts,
                                const std::map<std::int32_t, std::int64_t>& ledger,
                                const char* what) -> std::optional<std::string> {
        std::set<std::int32_t> currencies;
        for (const auto& [currency, amount] : accounts) {
            currencies.insert(currency);
        }
        for (const auto& [currency, amount] : ledger) {
            currencies.insert(currency);
        }
        for (const std::int32_t currency : currencies) {
            const auto found = accounts.find(currency);
            const Wide summed = found == accounts.end() ? 0 : found->second;
            const Wide counted = value_in(ledger, currency);
            if (every_account_ ? summed != counted : summed > counted) {
                return std::string{"currency "} + std::to_string(currency) + ": the accounts' "
                       + what + " sum to " + text(summed) + ", the totals count " + text(counted);
            }
        }
        return std::nullopt;
    };
    if (std::optional<std::string> broken =
            compare(withdrawals, state.totals.withdrawal_holds, "withdrawal holds")) {
        return broken;
    }
    return compare(orders, state.totals.orders_balances, "order holds");
}

std::optional<std::string> MoneyCheck::check(const OrderCommand& cmd,
                                             const EventPoolView& events,
                                             MoneyState after) {
    if (cmd.command == OrderCommandType::RESET && success(cmd)) {
        start(std::move(after));
        return check_state(before_);
    }
    for (const auto& [uid, account] : after.accounts) {
        if (!account.positions.empty()) {
            had_positions_.insert(uid);
        }
    }
    // Accounts first: they note who traded futures, whose balance may then go below zero.
    bool traded = false;
    std::optional<std::string> broken = check_accounts(cmd, events, after, traded);
    if (!broken) {
        broken = check_state(after);
    }
    if (!broken) {
        broken = check_ledgers(cmd, traded, after);
    }
    if (!broken) {
        broken = check_withdrawals(cmd, after);
    }
    if (!broken) {
        broken = check_closed_accounts(cmd, after);
    }
    before_ = std::move(after);
    return broken;
}

std::optional<std::string> MoneyCheck::check_accounts(const OrderCommand& cmd,
                                                      const EventPoolView& events,
                                                      const MoneyState& after,
                                                      bool& traded) {
    std::map<Key, Wide> exact;
    std::set<Key> loose; // moves by an amount the check does not work out
    std::set<std::int64_t> free_accounts;
    std::map<std::int64_t, int> funding_sign; // -1: may only pay, 1: may only receive, 0: nothing
    std::int32_t funding_currency = 0;

    // A binary command's or query's chain is report sections, not trades.
    if (cmd.matcher_event != kNoEvent && cmd.command != OrderCommandType::BINARY_DATA_QUERY
        && cmd.command != OrderCommandType::BINARY_DATA_COMMAND) {
        const bool every_symbol = cmd.command == OrderCommandType::CANCEL_ACCOUNT_ORDERS;
        std::int64_t taker = cmd.uid;
        OrderAction side = cmd.action;
        for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = events[ref].next) {
            const MatcherTradeEvent& ev = events[ref];
            if (ev.event_type == MatcherEventType::BINARY_EVENT) {
                break;
            }
            if (is_taker_marker(ev.event_type)) {
                taker = ev.matched_order_uid;
                side = marker_side(ev.event_type);
                continue;
            }
            if (ev.event_type != MatcherEventType::TRADE) {
                continue; // a release: hold to balance, the total stays
            }
            traded = true;
            const CoreSymbolSpecification* spec = specs_(every_symbol ? ev.section : cmd.symbol);
            if (spec == nullptr) {
                continue;
            }
            const std::int64_t maker = ev.matched_order_uid;
            loose.insert({taker, spec->quote_currency});
            loose.insert({maker, spec->quote_currency});
            if (!spec->is_spot()) {
                // A position opened and closed within the command is never seen in a state.
                had_positions_.insert(taker);
                had_positions_.insert(maker);
            } else {
                const Wide base = Wide{ev.size} * spec->base_scale_k;
                const Wide bought = side == OrderAction::BID ? base : -base;
                exact[{taker, spec->base_currency}] += bought;
                exact[{maker, spec->base_currency}] -= bought;
            }
        }
    }

    const CoreSymbolSpecification* spec = specs_(cmd.symbol);
    switch (cmd.command) {
    case OrderCommandType::BALANCE_ADJUSTMENT:
        if (success(cmd) && adjustment_type(cmd) != BalanceAdjustmentType::INSURANCE) {
            exact[{cmd.uid, cmd.symbol}] += cmd.price;
        }
        break;
    case OrderCommandType::WITHDRAW_HOLD:
    case OrderCommandType::WITHDRAW_CANCEL:
        if (success(cmd)) {
            exact[{cmd.uid, cmd.symbol}] += 0; // balance to hold and back
        }
        break;
    case OrderCommandType::WITHDRAW_SETTLE:
        if (success(cmd)) {
            exact[{cmd.uid, cmd.symbol}] -= cmd.price;
        }
        break;
    case OrderCommandType::FUNDING:
        if (success(cmd) && spec != nullptr) {
            funding_currency = spec->quote_currency;
            for (const auto& [uid, signed_size] : holders(before_, cmd.symbol)) {
                const Wide owed = Wide{signed_size} * cmd.price;
                funding_sign[uid] = owed > 0 ? -1 : owed < 0 ? 1 : 0;
            }
        }
        break;
    case OrderCommandType::SETTLE_SYMBOL:
    case OrderCommandType::LIQUIDATE:
        if (spec != nullptr) {
            for (const auto& [uid, signed_size] : holders(before_, cmd.symbol)) {
                if (cmd.command == OrderCommandType::SETTLE_SYMBOL || uid == cmd.uid) {
                    loose.insert({uid, spec->quote_currency});
                }
            }
        }
        break;
    case OrderCommandType::DELEVERAGE:
        if (spec != nullptr) {
            loose.insert({cmd.uid, spec->quote_currency});
            loose.insert({cmd.order_id, spec->quote_currency});
        }
        break;
    case OrderCommandType::BINARY_DATA_COMMAND:
        // A load opens new accounts; it never adds to existing ones.
        for (const auto& [uid, account] : after.accounts) {
            const auto was = before_.accounts.find(uid);
            if (was == before_.accounts.end() || !was->second.found) {
                free_accounts.insert(uid);
            }
        }
        break;
    default:
        break;
    }

    const std::map<Key, Wide> was = account_totals(before_, specs_);
    const std::map<Key, Wide> now = account_totals(after, specs_);
    std::set<Key> keys;
    for (const std::map<Key, Wide>* source :
         std::initializer_list<const std::map<Key, Wide>*>{&was, &now, &exact}) {
        for (const auto& [key, value] : *source) {
            if (after.accounts.contains(key.first) && before_.accounts.contains(key.first)) {
                keys.insert(key);
            }
        }
    }
    const std::string command{name(cmd.command)};
    for (const Key& key : keys) {
        const auto before_it = was.find(key);
        const auto after_it = now.find(key);
        const Wide moved = (after_it == now.end() ? 0 : after_it->second)
                           - (before_it == was.end() ? 0 : before_it->second);
        if (const auto expected = exact.find(key); expected != exact.end()) {
            if (moved != expected->second) {
                return account_text(key) + ": " + command + " moved its total by " + text(moved)
                       + ", which it explains by " + text(expected->second);
            }
            continue;
        }
        if (loose.contains(key) || free_accounts.contains(key.first)) {
            continue;
        }
        if (const auto sign = funding_sign.find(key.first);
            sign != funding_sign.end() && key.second == funding_currency) {
            if (sign->second == 0 ? moved != 0 : sign->second < 0 ? moved > 0 : moved < 0) {
                return account_text(key) + ": funding moved its total by " + text(moved)
                       + ", against the direction of the rate";
            }
            continue;
        }
        if (moved != 0) {
            return account_text(key) + ": " + command + " moved its total by " + text(moved)
                   + ", which nothing in the command explains";
        }
    }
    return std::nullopt;
}

std::optional<std::string> MoneyCheck::check_ledgers(const OrderCommand& cmd,
                                                     bool traded,
                                                     const MoneyState& after) const {
    const TotalCurrencyBalanceReport& was = before_.totals;
    const TotalCurrencyBalanceReport& now = after.totals;
    const bool ok = success(cmd);
    const std::optional<BalanceAdjustmentType> type =
        cmd.command == OrderCommandType::BALANCE_ADJUSTMENT ? adjustment_type(cmd) : std::nullopt;

    struct Expected {
        bool any = false;
        Wide at_currency = 0;
    };
    Expected adjustments;
    Expected suspends;
    Expected insurance;
    Expected fees{.any = traded};
    Expected withdrawals;
    switch (cmd.command) {
    case OrderCommandType::BALANCE_ADJUSTMENT:
        if (ok && type == BalanceAdjustmentType::SUSPEND) {
            suspends.at_currency = -Wide{cmd.price};
        } else if (ok && type.has_value()) {
            adjustments.at_currency = -Wide{cmd.price};
            if (type == BalanceAdjustmentType::INSURANCE) {
                insurance.at_currency = cmd.price;
            }
        }
        break;
    case OrderCommandType::WITHDRAW_HOLD:
        withdrawals.at_currency = ok ? cmd.price : 0;
        break;
    case OrderCommandType::WITHDRAW_SETTLE:
        adjustments.at_currency = ok ? cmd.price : 0;
        withdrawals.at_currency = ok ? -Wide{cmd.price} : 0;
        break;
    case OrderCommandType::WITHDRAW_CANCEL:
        withdrawals.at_currency = ok ? -Wide{cmd.price} : 0;
        break;
    case OrderCommandType::FUNDING:
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
    case OrderCommandType::SETTLE_SYMBOL:
        insurance.any = true;
        break;
    case OrderCommandType::BINARY_DATA_COMMAND:
        adjustments.any = true;
        break;
    default:
        break;
    }

    const auto check_one = [&](const std::map<std::int32_t, std::int64_t>& before,
                               const std::map<std::int32_t, std::int64_t>& after_values,
                               const Expected& expected,
                               const char* ledger) -> std::optional<std::string> {
        if (expected.any) {
            return std::nullopt;
        }
        std::set<std::int32_t> currencies{cmd.symbol};
        for (const auto* source : {&before, &after_values}) {
            for (const auto& [currency, amount] : *source) {
                currencies.insert(currency);
            }
        }
        for (const std::int32_t currency : currencies) {
            const Wide moved = value_in(after_values, currency) - value_in(before, currency);
            const Wide wanted = currency == cmd.symbol ? expected.at_currency : 0;
            if (moved != wanted) {
                return std::string{"currency "} + std::to_string(currency) + ": "
                       + std::string{name(cmd.command)} + " moved the " + ledger + " by "
                       + text(moved) + ", not " + text(wanted);
            }
        }
        return std::nullopt;
    };
    if (auto broken = check_one(was.adjustments, now.adjustments, adjustments, "adjustments")) {
        return broken;
    }
    if (auto broken = check_one(was.suspends, now.suspends, suspends, "suspends")) {
        return broken;
    }
    if (auto broken = check_one(was.insurance, now.insurance, insurance, "insurance fund")) {
        return broken;
    }
    if (auto broken = check_one(was.fees, now.fees, fees, "fees")) {
        return broken;
    }
    return check_one(was.withdrawal_holds, now.withdrawal_holds, withdrawals, "withdrawal holds");
}

std::optional<std::string> MoneyCheck::check_withdrawals(const OrderCommand& cmd,
                                                         const MoneyState& after) {
    const bool followed = after.accounts.contains(cmd.uid);
    if (success(cmd) && followed) {
        const std::pair<std::int64_t, std::int64_t> key{cmd.uid, cmd.order_id};
        if (cmd.command == OrderCommandType::WITHDRAW_HOLD) {
            holds_[key] =
                PendingWithdrawal{.id = cmd.order_id, .currency = cmd.symbol, .amount = cmd.price};
        } else if (cmd.command == OrderCommandType::WITHDRAW_SETTLE
                   || cmd.command == OrderCommandType::WITHDRAW_CANCEL) {
            const auto found = holds_.find(key);
            if (found == holds_.end()) {
                return "account " + std::to_string(cmd.uid) + ": " + std::string{name(cmd.command)}
                       + " ended withdrawal " + std::to_string(cmd.order_id)
                       + ", which no command held";
            }
            if (found->second.amount != cmd.price || found->second.currency != cmd.symbol) {
                return "account " + std::to_string(cmd.uid) + ": withdrawal "
                       + std::to_string(cmd.order_id) + " ended with another amount or currency "
                       + "than it was held with";
            }
            holds_.erase(found);
        }
    }
    for (const auto& [uid, account] : after.accounts) {
        std::vector<PendingWithdrawal> made;
        for (auto it = holds_.lower_bound({uid, INT64_MIN});
             it != holds_.end() && it->first.first == uid; ++it) {
            made.push_back(it->second);
        }
        if (made != account.withdrawals) {
            return "account " + std::to_string(uid)
                   + ": its withdrawal holds are not the ones the commands made";
        }
    }
    return std::nullopt;
}

std::optional<std::string> MoneyCheck::check_closed_accounts(const OrderCommand& cmd,
                                                             const MoneyState& after) const {
    if (!success(cmd)) {
        return std::nullopt;
    }
    const CoreSymbolSpecification* spec = specs_(cmd.symbol);
    if (spec == nullptr || !spec->is_futures()) {
        return std::nullopt;
    }
    std::vector<std::int64_t> closed;
    switch (cmd.command) {
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
        if (cmd.matcher_event != kNoEvent) {
            closed.push_back(cmd.uid);
            if (cmd.command == OrderCommandType::DELEVERAGE) {
                closed.push_back(cmd.order_id);
            }
        }
        break;
    case OrderCommandType::SETTLE_SYMBOL:
        for (const auto& [uid, signed_size] : holders(before_, cmd.symbol)) {
            closed.push_back(uid);
        }
        break;
    default:
        return std::nullopt;
    }
    for (const std::int64_t uid : closed) {
        const auto found = after.accounts.find(uid);
        if (found == after.accounts.end()) {
            continue;
        }
        const auto balance = found->second.balances.find(spec->quote_currency);
        if (balance != found->second.balances.end() && balance->second < 0) {
            return "account " + std::to_string(uid) + ": " + std::string{name(cmd.command)}
                   + " left its balance at " + std::to_string(balance->second)
                   + ", which the insurance fund should have made whole";
        }
    }
    return std::nullopt;
}

} // namespace oeme::core
