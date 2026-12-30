// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/user_profile.hpp"

namespace oeme::core {

const std::int64_t* UserProfile::account(std::int32_t currency) const noexcept {
    for (std::size_t i = 0; i < hot_.inline_accounts; ++i) {
        if (hot_.currencies[i] == currency) {
            return &hot_.amounts[i];
        }
    }
    for (const auto& [held, amount] : overflow_) {
        if (held == currency) {
            return &amount;
        }
    }
    return nullptr;
}

std::int64_t& UserProfile::open_account(std::int32_t currency) {
    if (const std::int64_t* found = account(currency)) {
        return const_cast<std::int64_t&>(*found);
    }
    if (hot_.inline_accounts < kInlineAccounts) {
        const std::size_t at = hot_.inline_accounts++;
        hot_.currencies[at] = currency;
        hot_.amounts[at] = 0;
        return hot_.amounts[at];
    }
    return overflow_.emplace_back(currency, 0).second;
}

std::int64_t UserProfile::balance(std::int32_t currency) const noexcept {
    const std::int64_t* found = account(currency);
    return found == nullptr ? 0 : *found;
}

std::int64_t UserProfile::add_to_other_balance(std::int32_t currency, std::int64_t delta) {
    std::int64_t& amount = open_account(currency);
    amount += delta;
    return amount;
}

void UserProfile::set_balance(std::int32_t currency, std::int64_t amount) {
    open_account(currency) = amount;
}

bool UserProfile::has_non_empty_accounts() const noexcept {
    bool any = false;
    for_each_account([&any](std::int32_t, std::int64_t amount) { any = any || amount != 0; });
    return any;
}

UserProfile::UserProfile(const UserProfile& other)
    : hot_{other.hot_},
      position_{other.position_},
      adjustments_counter_{other.adjustments_counter_},
      overflow_{other.overflow_},
      more_positions_{other.more_positions_ != nullptr
                          ? std::make_unique<PositionMap>(*other.more_positions_)
                          : nullptr} {}

UserProfile& UserProfile::operator=(const UserProfile& other) {
    if (this != &other) {
        UserProfile copy{other};
        *this = std::move(copy);
    }
    return *this;
}

const SymbolPositionRecord* UserProfile::position(std::int32_t symbol) const noexcept {
    if (hot_.inline_position != 0 && hot_.position_symbol == symbol) {
        return &position_;
    }
    if (more_positions_ == nullptr) {
        return nullptr;
    }
    const auto it = more_positions_->find(symbol);
    return it == more_positions_->end() ? nullptr : &it->second;
}

SymbolPositionRecord* UserProfile::position(std::int32_t symbol) noexcept {
    return const_cast<SymbolPositionRecord*>(std::as_const(*this).position(symbol));
}

SymbolPositionRecord& UserProfile::open_position(std::int32_t symbol, std::int32_t currency) {
    if (SymbolPositionRecord* found = position(symbol)) {
        return *found;
    }

    SymbolPositionRecord* record = nullptr;
    if (hot_.inline_position == 0) {
        position_ = SymbolPositionRecord{};
        hot_.inline_position = 1;
        hot_.position_symbol = symbol;
        record = &position_;
    } else {
        if (more_positions_ == nullptr) {
            more_positions_ = std::make_unique<PositionMap>();
        }
        record = &(*more_positions_)[symbol];
    }
    record->uid = hot_.uid;
    record->symbol = symbol;
    record->currency = currency;
    return *record;
}

bool UserProfile::remove_position(std::int32_t symbol) {
    // The slot is not refilled from the map: callers may hold references to other positions.
    if (hot_.inline_position != 0 && hot_.position_symbol == symbol) {
        hot_.inline_position = 0;
        return true;
    }
    return more_positions_ != nullptr && more_positions_->erase(symbol) != 0;
}

StateHash UserProfile::state_hash() const noexcept {
    UnorderedHash positions_hash;
    for_each_position([&positions_hash](std::int32_t symbol, const SymbolPositionRecord& record) {
        positions_hash.entry(symbol, record.state_hash());
    });

    UnorderedHash accounts_hash;
    for_each_account([&accounts_hash](std::int32_t currency, std::int64_t amount) {
        accounts_hash.entry(currency, hash_word(amount));
    });

    // Folded in only when set, so a plain profile keeps the plain hash.
    OrderedHash hash;
    hash.field(hot_.uid)
        .add(positions_hash.finish())
        .field(adjustments_counter_)
        .add(accounts_hash.finish())
        .field(hot_.status);
    if (hot_.account_class != 0 || hot_.open_orders != 0) {
        hash.field(hot_.account_class).field(hot_.open_orders);
    }
    return hash.finish();
}

bool UserProfile::validate_internal_state() const noexcept {
    bool valid = true;
    for_each_position([this, &valid](std::int32_t symbol, const SymbolPositionRecord& record) {
        if (record.symbol != symbol || record.uid != hot_.uid
            || !record.validate_internal_state()) {
            valid = false;
        }
    });
    return valid;
}

} // namespace oeme::core
