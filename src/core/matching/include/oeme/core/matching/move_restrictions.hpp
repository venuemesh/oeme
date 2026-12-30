// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/core_command.hpp"
#include "oeme/core/model/enums.hpp"

#include <array>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <unordered_set>

namespace oeme::core {

/// A copy of R1's state: in no snapshot or hash, rebuilt from the risk shards after a load.
class MoveRestrictions {
public:
    static constexpr std::size_t kAccountClasses = 256;

    explicit MoveRestrictions(bool classes_apply = true) noexcept : classes_apply_{classes_apply} {}

    [[nodiscard]] CommandResultCode refusal(std::int64_t uid) const noexcept {
        if (refused_.empty()) [[likely]] {
            return CommandResultCode::SUCCESS;
        }
        const std::uint64_t bit = mix(uid) % kFilterBits;
        if (((filter_[bit / 64] >> (bit % 64)) & 1U) == 0) {
            return CommandResultCode::SUCCESS;
        }
        const auto found = refused_.find(uid);
        return found == refused_.end() ? CommandResultCode::SUCCESS : found->second;
    }

    void apply(const CoreCommand& cmd) {
        if (cmd.result_code != CommandResultCode::SUCCESS) {
            return;
        }
        switch (cmd.command) {
        case OrderCommandType::SUSPEND_USER:
            set_suspended(cmd.uid, true);
            break;
        case OrderCommandType::RESUME_USER:
            set_suspended(cmd.uid, false);
            break;
        case OrderCommandType::SET_ACCOUNT_CLASS:
            set_class(cmd.uid, static_cast<std::uint8_t>(cmd.size));
            break;
        case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
            // The mode is the packed word's low byte; the fee discount sits above it.
            set_class_mode(static_cast<std::size_t>(cmd.symbol),
                           (cmd.reserve_bid_price & 0xFF) == to_code(AccountMode::CANCEL_ONLY));
            break;
        default:
            break;
        }
    }

    void set_user(std::int64_t uid, bool suspended, std::uint8_t account_class) {
        if (suspended) {
            suspended_.insert(uid);
        } else {
            suspended_.erase(uid);
        }
        set_class(uid, account_class);
    }

    void set_class_mode(std::size_t account_class, bool cancel_only) {
        if (account_class >= kAccountClasses || cancel_only_[account_class] == cancel_only) {
            return;
        }
        cancel_only_[account_class] = cancel_only;
        rebuild();
    }

    void clear() {
        suspended_.clear();
        classes_.clear();
        cancel_only_.reset();
        refused_.clear();
        filter_.fill(0);
    }

    [[nodiscard]] const std::unordered_map<std::int64_t, CommandResultCode>& refused()
        const noexcept {
        return refused_;
    }

private:
    static constexpr std::size_t kFilterBits = 4096;

    [[nodiscard]] static constexpr std::uint64_t mix(std::int64_t uid) noexcept {
        auto x = static_cast<std::uint64_t>(uid);
        x ^= x >> 33;
        x *= 0xff51afd7ed558ccdULL;
        x ^= x >> 33;
        return x;
    }

    void set_suspended(std::int64_t uid, bool suspended) {
        if (suspended) {
            suspended_.insert(uid);
        } else {
            suspended_.erase(uid);
        }
        refresh(uid);
    }

    void set_class(std::int64_t uid, std::uint8_t account_class) {
        if (account_class == 0) {
            classes_.erase(uid);
        } else {
            classes_[uid] = account_class;
        }
        refresh(uid);
    }

    /// Suspension is checked first, as R1 does.
    [[nodiscard]] CommandResultCode verdict(std::int64_t uid) const {
        if (suspended_.contains(uid)) {
            return CommandResultCode::USER_MGMT_USER_SUSPENDED;
        }
        if (classes_apply_) {
            if (const auto found = classes_.find(uid);
                found != classes_.end() && cancel_only_[found->second]) {
                return CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY;
            }
        }
        return CommandResultCode::SUCCESS;
    }

    void refresh(std::int64_t uid) {
        const CommandResultCode code = verdict(uid);
        if (code == CommandResultCode::SUCCESS) {
            if (refused_.erase(uid) != 0) {
                refilter();
            }
            return;
        }
        refused_[uid] = code;
        const std::uint64_t bit = mix(uid) % kFilterBits;
        filter_[bit / 64] |= std::uint64_t{1} << (bit % 64);
    }

    void rebuild() {
        refused_.clear();
        for (const std::int64_t uid : suspended_) {
            refused_[uid] = CommandResultCode::USER_MGMT_USER_SUSPENDED;
        }
        for (const auto& [uid, account_class] : classes_) {
            if (const CommandResultCode code = verdict(uid); code != CommandResultCode::SUCCESS) {
                refused_[uid] = code;
            }
        }
        refilter();
    }

    /// A bit cannot be taken out for one user, since another may share it.
    void refilter() {
        filter_.fill(0);
        for (const auto& [uid, code] : refused_) {
            const std::uint64_t bit = mix(uid) % kFilterBits;
            filter_[bit / 64] |= std::uint64_t{1} << (bit % 64);
        }
    }

    bool classes_apply_;
    std::unordered_set<std::int64_t> suspended_;
    std::unordered_map<std::int64_t, std::uint8_t> classes_;
    std::bitset<kAccountClasses> cancel_only_;
    std::unordered_map<std::int64_t, CommandResultCode> refused_;
    std::array<std::uint64_t, kFilterBits / 64> filter_{};
};

} // namespace oeme::core
