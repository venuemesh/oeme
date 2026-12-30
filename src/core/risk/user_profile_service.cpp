// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/user_profile_service.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <algorithm>

namespace oeme::core {

CommandResultCode UserProfileService::add_user(std::int64_t uid) {
    if (!profiles_.try_emplace(uid).second) {
        return CommandResultCode::USER_MGMT_USER_ALREADY_EXISTS;
    }
    return CommandResultCode::SUCCESS;
}

CommandResultCode UserProfileService::adjust_balance(std::int64_t uid,
                                                     std::int32_t currency,
                                                     std::int64_t amount,
                                                     std::int64_t transaction_id,
                                                     BalanceAdjustmentType type) {
    UserProfile* const found = profiles_.find(uid);
    if (found == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    UserProfile& profile = *found;

    if (profile.is_suspended()) {
        return CommandResultCode::USER_MGMT_USER_SUSPENDED;
    }

    // Strictly increasing per user, so a journal replay reapplies nothing.
    if (transaction_id == profile.adjustments_counter()) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
    }
    if (transaction_id < profile.adjustments_counter()) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY;
    }
    const CommandResultCode applied = apply(profile, currency, amount, type);
    if (applied == CommandResultCode::SUCCESS) {
        profile.set_adjustments_counter(transaction_id);
    }
    return applied;
}

CommandResultCode UserProfileService::load_balance(std::int64_t uid,
                                                   std::int32_t currency,
                                                   std::int64_t amount) {
    UserProfile* const found = profiles_.find(uid);
    if (found == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    return apply(*found, currency, amount, BalanceAdjustmentType::ADJUSTMENT);
}

CommandResultCode UserProfileService::apply(UserProfile& profile,
                                            std::int32_t currency,
                                            std::int64_t amount,
                                            BalanceAdjustmentType type) {
    // Neither the balance nor its counter entry may wrap; checked before anything moves.
    std::int64_t new_balance = 0;
    if (__builtin_add_overflow(profile.balance(currency), amount, &new_balance)) {
        return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
    }
    if (amount < 0 && new_balance < 0) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF;
    }
    auto& counters = type == BalanceAdjustmentType::SUSPEND ? suspends_ : adjustments_;
    const auto counted = counters.find(currency);
    std::int64_t new_counter = 0;
    if (__builtin_sub_overflow(counted == counters.end() ? 0 : counted->second, amount,
                               &new_counter)) {
        return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
    }

    profile.add_to_balance(currency, amount);

    // Negated on purpose: the counter is the other entry of a double-entry identity.
    counters[currency] = new_counter;

    return CommandResultCode::SUCCESS;
}

CommandResultCode UserProfileService::suspend(std::int64_t uid) {
    UserProfile* const profile = profiles_.find(uid);
    if (profile == nullptr) {
        return CommandResultCode::USER_MGMT_USER_NOT_FOUND;
    }

    if (profile->is_suspended()) {
        return CommandResultCode::USER_MGMT_USER_ALREADY_SUSPENDED;
    }
    if (profile->has_positions()) {
        return CommandResultCode::USER_MGMT_USER_NOT_SUSPENDABLE_HAS_POSITIONS;
    }
    if (profile->has_non_empty_accounts()) {
        return CommandResultCode::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS;
    }
    // A held withdrawal is still the user's money.
    if (const auto found = withdrawals_.find(uid);
        found != withdrawals_.end() && !found->second.pending.empty()) {
        return CommandResultCode::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS;
    }

    // Marked, not erased: the kept adjustment counter stops a retried deposit paying twice.
    profile->set_status(UserStatus::SUSPENDED);
    return CommandResultCode::SUCCESS;
}

CommandResultCode UserProfileService::resume(std::int64_t uid) {
    UserProfile* const profile = profiles_.find(uid);
    if (profile == nullptr) {
        static_cast<void>(profiles_.try_emplace(uid));
        return CommandResultCode::SUCCESS;
    }

    if (!profile->is_suspended()) {
        return CommandResultCode::USER_MGMT_USER_NOT_SUSPENDED;
    }

    profile->set_status(UserStatus::ACTIVE);
    return CommandResultCode::SUCCESS;
}

CommandResultCode UserProfileService::check_withdrawal_id(std::int64_t uid,
                                                          std::int64_t id) const noexcept {
    const auto found = withdrawals_.find(uid);
    const std::int64_t last = found == withdrawals_.end() ? 0 : found->second.last_id;
    if (id == last) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
    }
    if (id < last) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY;
    }
    return CommandResultCode::SUCCESS;
}

void UserProfileService::hold_withdrawal(UserProfile& profile,
                                         std::int64_t id,
                                         std::int32_t currency,
                                         std::int64_t amount) {
    profile.add_to_balance(currency, -amount);
    Withdrawals& state = withdrawals_[profile.uid()];
    state.last_id = id;
    // Ids increase, so appending keeps the holds in id order.
    state.pending.push_back(PendingWithdrawal{.id = id, .currency = currency, .amount = amount});
}

CommandResultCode UserProfileService::finish_withdrawal(std::int64_t uid,
                                                        std::int64_t id,
                                                        bool settle,
                                                        PendingWithdrawal& done) {
    UserProfile* const profile = profiles_.find(uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    const auto found = withdrawals_.find(uid);
    if (found == withdrawals_.end() || id > found->second.last_id || id <= 0) {
        return CommandResultCode::USER_MGMT_UNKNOWN_WITHDRAWAL;
    }
    std::vector<PendingWithdrawal>& pending = found->second.pending;
    const auto hold = std::ranges::find(pending, id, &PendingWithdrawal::id);
    if (hold == pending.end()) {
        // Already ended: a retry, which changes nothing.
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
    }
    if (settle) {
        // The counter entry, as `apply` books a negative adjustment.
        std::int64_t counter = 0;
        if (__builtin_add_overflow(adjustments(hold->currency), hold->amount, &counter)) {
            return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
        }
        adjustments_[hold->currency] = counter;
    } else {
        std::int64_t balance = 0;
        if (__builtin_add_overflow(profile->balance(hold->currency), hold->amount, &balance)) {
            return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
        }
        profile->add_to_balance(hold->currency, hold->amount);
    }
    done = *hold;
    pending.erase(hold);
    return CommandResultCode::SUCCESS;
}

std::int64_t UserProfileService::withdrawal_held(std::int64_t uid,
                                                 std::int32_t currency) const noexcept {
    std::int64_t held = 0;
    for_each_withdrawal_of(uid, [&held, currency](const PendingWithdrawal& hold) {
        if (hold.currency == currency) {
            held += hold.amount;
        }
    });
    return held;
}

UserProfile* UserProfileService::find(std::int64_t uid) noexcept {
    return profiles_.find(uid);
}

const UserProfile* UserProfileService::find(std::int64_t uid) const noexcept {
    return profiles_.find(uid);
}

UserProfile& UserProfileService::get_or_create_suspended(std::int64_t uid) {
    const auto [profile, created] = profiles_.try_emplace(uid);
    if (created) {
        profile->set_status(UserStatus::SUSPENDED);
    }
    return *profile;
}

std::int64_t UserProfileService::adjustments(std::int32_t currency) const noexcept {
    const auto it = adjustments_.find(currency);
    return it == adjustments_.end() ? 0 : it->second;
}

std::int64_t UserProfileService::suspends(std::int32_t currency) const noexcept {
    const auto it = suspends_.find(currency);
    return it == suspends_.end() ? 0 : it->second;
}

void UserProfileService::reset() {
    profiles_.clear();
    adjustments_.clear();
    suspends_.clear();
    withdrawals_.clear();
}

StateHash UserProfileService::state_hash() const {
    UnorderedHash profiles;
    profiles_.for_each([&profiles](std::int64_t uid, const UserProfile& profile) {
        profiles.entry(uid, profile.state_hash());
    });

    UnorderedHash adjustments;
    for (const auto& [currency, amount] : adjustments_) {
        adjustments.entry(currency, hash_word(amount));
    }

    UnorderedHash suspends;
    for (const auto& [currency, amount] : suspends_) {
        suspends.entry(currency, hash_word(amount));
    }

    OrderedHash hash{};
    hash.add(profiles.finish()).add(adjustments.finish()).add(suspends.finish());
    // Only if anyone has withdrawn, so a core without withdrawals keeps its hash.
    if (!withdrawals_.empty()) {
        UnorderedHash withdrawals;
        for (const auto& [uid, state] : withdrawals_) {
            OrderedHash one{};
            one.field(state.last_id);
            for (const PendingWithdrawal& hold : state.pending) {
                one.field(hold.id).field(hold.currency).field(hold.amount);
            }
            withdrawals.entry(uid, one.finish());
        }
        hash.add(withdrawals.finish());
    }
    return hash.finish();
}

bool UserProfileService::validate_internal_state() const {
    bool valid = true;
    profiles_.for_each([this, &valid](std::int64_t uid, const UserProfile& profile) {
        if (find(uid) != &profile || !profile.validate_internal_state()) {
            valid = false;
        }
    });
    for (const auto& [uid, state] : withdrawals_) {
        if (find(uid) == nullptr) {
            valid = false;
        }
        std::int64_t previous = 0;
        for (const PendingWithdrawal& hold : state.pending) {
            if (hold.amount <= 0 || hold.id <= previous || hold.id > state.last_id) {
                valid = false;
            }
            previous = hold.id;
        }
    }
    return valid;
}

void UserProfileService::write_snapshot(BytesWriter& out) const {
    out.write_i32(static_cast<std::int32_t>(profiles_.size()));
    profiles_.for_each([&out](std::int64_t, const UserProfile& profile) {
        oeme::core::write_snapshot(out, profile);
    });

    out.write_i32(static_cast<std::int32_t>(adjustments_.size()));
    for (const auto* entry : in_key_order(adjustments_)) {
        out.write_i32(entry->first);
        out.write_i64(entry->second);
    }

    out.write_i32(static_cast<std::int32_t>(suspends_.size()));
    for (const auto* entry : in_key_order(suspends_)) {
        out.write_i32(entry->first);
        out.write_i64(entry->second);
    }

    out.write_i32(static_cast<std::int32_t>(withdrawals_.size()));
    for (const auto* entry : in_key_order(withdrawals_)) {
        out.write_i64(entry->first);
        out.write_i64(entry->second.last_id);
        out.write_i32(static_cast<std::int32_t>(entry->second.pending.size()));
        for (const PendingWithdrawal& hold : entry->second.pending) {
            out.write_i64(hold.id);
            out.write_i32(hold.currency);
            out.write_i64(hold.amount);
        }
    }
}

namespace {

/// `int32 count`, then `count` pairs of `int32 currency` and `int64 amount`.
bool read_currency_map(BytesReader& in, std::unordered_map<std::int32_t, std::int64_t>& out) {
    out.clear();
    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 12U > in.remaining()) {
        return false;
    }
    for (std::int32_t i = 0; i < *count; ++i) {
        const std::optional<std::int32_t> currency = in.read_i32();
        const std::optional<std::int64_t> amount = in.read_i64();
        if (!currency.has_value() || !amount.has_value()) {
            return false;
        }
        out[*currency] = *amount;
    }
    return true;
}

/// `int32 count`, then per user `int64 uid`, `int64 last id`, `int32 holds` and each hold's
/// `int64 id`, `int32 currency`, `int64 amount`.
bool read_withdrawals(BytesReader& in,
                      std::unordered_map<std::int64_t, std::vector<PendingWithdrawal>>& pending,
                      std::unordered_map<std::int64_t, std::int64_t>& last_ids) {
    const std::optional<std::int32_t> users = in.read_i32();
    if (!users.has_value() || *users < 0
        || static_cast<std::size_t>(*users) * 20U > in.remaining()) {
        return false;
    }
    for (std::int32_t i = 0; i < *users; ++i) {
        const std::optional<std::int64_t> uid = in.read_i64();
        const std::optional<std::int64_t> last = in.read_i64();
        const std::optional<std::int32_t> holds = in.read_i32();
        if (!uid || !last || !holds || *holds < 0
            || static_cast<std::size_t>(*holds) * 20U > in.remaining()
            || !last_ids.try_emplace(*uid, *last).second) {
            return false;
        }
        std::vector<PendingWithdrawal>& into = pending[*uid];
        for (std::int32_t h = 0; h < *holds; ++h) {
            const std::optional<std::int64_t> id = in.read_i64();
            const std::optional<std::int32_t> currency = in.read_i32();
            const std::optional<std::int64_t> amount = in.read_i64();
            if (!id || !currency || !amount) {
                return false;
            }
            into.push_back(PendingWithdrawal{.id = *id, .currency = *currency, .amount = *amount});
        }
    }
    return true;
}

} // namespace

bool UserProfileService::read_snapshot(BytesReader& in) {
    return read_snapshot(in, kSnapshotFormatVersion);
}

bool UserProfileService::read_snapshot(BytesReader& in, [[maybe_unused]] std::int32_t version) {
    profiles_.clear();
    adjustments_.clear();
    suspends_.clear();
    withdrawals_.clear();

    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 25U > in.remaining()) {
        return false;
    }

    for (std::int32_t i = 0; i < *count; ++i) {
        UserProfile profile{0};
        if (!oeme::core::read_snapshot(in, profile)) {
            return false;
        }
        const auto [slot, created] = profiles_.try_emplace(profile.uid());
        if (!created) {
            return false;
        }
        *slot = std::move(profile);
    }

    if (!read_currency_map(in, adjustments_) || !read_currency_map(in, suspends_)) {
        return false;
    }
    std::unordered_map<std::int64_t, std::vector<PendingWithdrawal>> pending;
    std::unordered_map<std::int64_t, std::int64_t> last_ids;
    if (!read_withdrawals(in, pending, last_ids)) {
        return false;
    }
    for (const auto& [uid, last] : last_ids) {
        Withdrawals& state = withdrawals_[uid];
        state.last_id = last;
        state.pending = std::move(pending[uid]);
    }
    return validate_internal_state();
}

} // namespace oeme::core
