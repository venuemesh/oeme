// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/position_record.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

namespace oeme::core {

struct PendingWithdrawal {
    std::int64_t id = 0;
    std::int32_t currency = 0;
    std::int64_t amount = 0;

    friend bool operator==(const PendingWithdrawal&, const PendingWithdrawal&) = default;
};

// Positions are handed out by reference, so none ever moves: removing the inline one leaves its
// slot empty, and map nodes stay put.
class alignas(64) UserProfile {
public:
    UserProfile() = default;

    explicit UserProfile(std::int64_t uid) noexcept : hot_{.uid = uid} {}

    UserProfile(const UserProfile& other);
    UserProfile& operator=(const UserProfile& other);
    UserProfile(UserProfile&&) noexcept = default;
    UserProfile& operator=(UserProfile&&) noexcept = default;
    ~UserProfile() = default;

    [[nodiscard]] std::int64_t uid() const noexcept { return hot_.uid; }

    [[nodiscard]] UserStatus status() const noexcept { return hot_.status; }
    void set_status(UserStatus status) noexcept { hot_.status = status; }
    [[nodiscard]] bool is_suspended() const noexcept {
        return hot_.status == UserStatus::SUSPENDED;
    }

    [[nodiscard]] std::uint8_t account_class() const noexcept { return hot_.account_class; }
    void set_account_class(std::uint8_t value) noexcept { hot_.account_class = value; }

    [[nodiscard]] std::int64_t open_orders() const noexcept { return hot_.open_orders; }
    void add_open_orders(std::int64_t delta) noexcept { hot_.open_orders += delta; }

    /// Ids strictly increase, so replay is idempotent.
    [[nodiscard]] std::int64_t adjustments_counter() const noexcept { return adjustments_counter_; }
    void set_adjustments_counter(std::int64_t value) noexcept { adjustments_counter_ = value; }

    [[nodiscard]] std::int64_t balance(std::int32_t currency) const noexcept;

    /// A negative result is allowed.
    std::int64_t add_to_balance(std::int32_t currency, std::int64_t delta) {
        for (std::size_t i = 0; i < hot_.inline_accounts; ++i) {
            if (hot_.currencies[i] == currency) {
                return hot_.amounts[i] += delta;
            }
        }
        return add_to_other_balance(currency, delta);
    }

    void set_balance(std::int32_t currency, std::int64_t amount);

    [[nodiscard]] std::size_t account_count() const noexcept {
        return hot_.inline_accounts + overflow_.size();
    }

    [[nodiscard]] bool has_non_empty_accounts() const noexcept;

    template <typename Fn>
    void for_each_account(Fn&& fn) const {
        for (std::size_t i = 0; i < hot_.inline_accounts; ++i) {
            fn(hot_.currencies[i], hot_.amounts[i]);
        }
        for (const auto& [currency, amount] : overflow_) {
            fn(currency, amount);
        }
    }

    static constexpr std::size_t kInlineAccounts = 3;

    [[nodiscard]] const SymbolPositionRecord* position(std::int32_t symbol) const noexcept;
    [[nodiscard]] SymbolPositionRecord* position(std::int32_t symbol) noexcept;

    SymbolPositionRecord& open_position(std::int32_t symbol, std::int32_t currency);

    bool remove_position(std::int32_t symbol);

    [[nodiscard]] std::size_t position_count() const noexcept {
        return hot_.inline_position + (more_positions_ != nullptr ? more_positions_->size() : 0U);
    }

    [[nodiscard]] bool has_positions() const noexcept { return position_count() != 0; }

    template <typename Fn>
    void for_each_position(Fn&& fn) const {
        if (hot_.inline_position != 0) {
            fn(hot_.position_symbol, position_);
        }
        if (more_positions_ != nullptr) {
            for (const auto& [symbol, record] : *more_positions_) {
                fn(symbol, record);
            }
        }
    }

    [[nodiscard]] StateHash state_hash() const noexcept;

    [[nodiscard]] bool validate_internal_state() const noexcept;

private:
    [[nodiscard]] const std::int64_t* account(std::int32_t currency) const noexcept;
    std::int64_t& open_account(std::int32_t currency);
    std::int64_t add_to_other_balance(std::int32_t currency, std::int64_t delta);

    // What a risk check reads, on the profile's first cache line.
    struct Hot {
        std::int64_t uid = 0;
        UserStatus status = UserStatus::ACTIVE;
        std::uint8_t inline_accounts = 0;
        std::uint8_t inline_position = 0;
        std::uint8_t account_class = 0;
        std::array<std::int32_t, kInlineAccounts> currencies{};
        /// Here so a lookup decides on this line alone.
        std::int32_t position_symbol = 0;
        std::array<std::int64_t, kInlineAccounts> amounts{};
        std::int64_t open_orders = 0;
    };
    static_assert(sizeof(Hot) == 64);

    using PositionMap = std::unordered_map<std::int32_t, SymbolPositionRecord>;

    Hot hot_;
    SymbolPositionRecord position_;
    std::int64_t adjustments_counter_ = 0;
    std::vector<std::pair<std::int32_t, std::int64_t>> overflow_;
    std::unique_ptr<PositionMap> more_positions_;
};

} // namespace oeme::core
