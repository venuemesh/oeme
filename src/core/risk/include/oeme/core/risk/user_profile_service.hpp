// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/state_hash.hpp"
#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/user_profile.hpp"
#include "oeme/core/risk/user_profile_store.hpp"

#include <cstdint>
#include <unordered_map>
#include <vector>

namespace oeme::core {

/// Deposits and withdrawals are accumulated negated so balances sum to zero.
class UserProfileService {
public:
    [[nodiscard]] CommandResultCode add_user(std::int64_t uid);

    /// Idempotent through a strictly increasing per-user transaction id.
    [[nodiscard]] CommandResultCode adjust_balance(std::int64_t uid,
                                                   std::int32_t currency,
                                                   std::int64_t amount,
                                                   std::int64_t transaction_id,
                                                   BalanceAdjustmentType type);

    /// Counted as a deposit but takes no transaction id, so the user's numbering is untouched.
    [[nodiscard]] CommandResultCode load_balance(std::int64_t uid,
                                                 std::int32_t currency,
                                                 std::int64_t amount);

    [[nodiscard]] CommandResultCode suspend(std::int64_t uid);

    /// Ids strictly increase per user, so a retried hold is not taken twice.
    [[nodiscard]] CommandResultCode check_withdrawal_id(std::int64_t uid,
                                                        std::int64_t id) const noexcept;

    /// Caller has checked `amount` and `check_withdrawal_id`.
    void hold_withdrawal(UserProfile& profile,
                         std::int64_t id,
                         std::int32_t currency,
                         std::int64_t amount);

    [[nodiscard]] CommandResultCode finish_withdrawal(std::int64_t uid,
                                                      std::int64_t id,
                                                      bool settle,
                                                      PendingWithdrawal& done);

    [[nodiscard]] std::int64_t withdrawal_held(std::int64_t uid,
                                               std::int32_t currency) const noexcept;

    template <typename Fn>
    void for_each_withdrawal_of(std::int64_t uid, Fn&& fn) const {
        const auto found = withdrawals_.find(uid);
        if (found != withdrawals_.end()) {
            for (const PendingWithdrawal& hold : found->second.pending) {
                fn(hold);
            }
        }
    }

    template <typename Fn>
    void for_each_withdrawal(Fn&& fn) const {
        for (const auto& [uid, state] : withdrawals_) {
            for (const PendingWithdrawal& hold : state.pending) {
                fn(uid, hold);
            }
        }
    }

    [[nodiscard]] CommandResultCode resume(std::int64_t uid);

    [[nodiscard]] UserProfile* find(std::int64_t uid) noexcept;
    [[nodiscard]] const UserProfile* find(std::int64_t uid) const noexcept;

    /// A suspended user's orders may still trade, so settlement recreates the profile SUSPENDED.
    UserProfile& get_or_create_suspended(std::int64_t uid);

    [[nodiscard]] std::size_t profile_count() const noexcept { return profiles_.size(); }

    const void* prefetch_slot(std::int64_t uid) const noexcept {
        return profiles_.prefetch_slot(uid);
    }
    const UserProfile* prefetch_profile(std::int64_t uid) const noexcept {
        return profiles_.prefetch_profile(uid);
    }

    [[nodiscard]] std::int64_t adjustments(std::int32_t currency) const noexcept;
    [[nodiscard]] std::int64_t suspends(std::int32_t currency) const noexcept;

    void reset();

    template <typename Fn>
    void for_each_profile(Fn&& fn) const {
        profiles_.for_each(fn);
    }

    void record_insurance_payment(std::int32_t currency, std::int64_t amount) {
        adjustments_[currency] -= amount;
    }

    template <typename Fn>
    void for_each_adjustment(Fn&& fn) const {
        for (const auto& [currency, amount] : adjustments_) {
            fn(currency, amount);
        }
    }

    template <typename Fn>
    void for_each_suspend(Fn&& fn) const {
        for (const auto& [currency, amount] : suspends_) {
            fn(currency, amount);
        }
    }

    [[nodiscard]] StateHash state_hash() const;

    [[nodiscard]] bool validate_internal_state() const;

    void write_snapshot(BytesWriter& out) const;
    [[nodiscard]] bool read_snapshot(BytesReader& in, std::int32_t version);
    [[nodiscard]] bool read_snapshot(BytesReader& in);

private:
    struct Withdrawals {
        std::int64_t last_id = 0;
        std::vector<PendingWithdrawal> pending;
    };

    [[nodiscard]] CommandResultCode apply(UserProfile& profile,
                                          std::int32_t currency,
                                          std::int64_t amount,
                                          BalanceAdjustmentType type);
    UserProfileStore profiles_;
    std::unordered_map<std::int32_t, std::int64_t> adjustments_;
    std::unordered_map<std::int32_t, std::int64_t> suspends_;
    std::unordered_map<std::int64_t, Withdrawals> withdrawals_;
};

} // namespace oeme::core
