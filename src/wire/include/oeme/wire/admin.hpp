// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/wire/frame.hpp"
#include "oeme/wire/order_entry.hpp"

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace oeme::wire {

/// Each action's comment names the request fields it reads.
enum class AdminAction : std::uint16_t {
    HALT_SYMBOL = 1, ///< symbol
    RESUME_SYMBOL = 2, ///< symbol
    CLOSE_SYMBOL = 3, ///< symbol
    MOVE_SYMBOL = 4, ///< symbol, value: the shard
    CANCEL_SYMBOL_ORDERS = 5, ///< symbol
    SET_MARK_PRICE = 6, ///< symbol, value: the mark
    SETTLE_SYMBOL = 7, ///< symbol, value: the settlement price
    FUNDING = 8, ///< symbol, value: the rate in 1e-8, transaction: the funding number
    ADD_ACCOUNT = 10, ///< uid
    SUSPEND_ACCOUNT = 11, ///< uid
    RESUME_ACCOUNT = 12, ///< uid
    SET_ACCOUNT_CLASS = 13, ///< uid, value: the class
    ADJUST_BALANCE = 14, ///< uid, currency, value: the amount, transaction
    KILL = 15, ///< uid, value: the cancel-only class
    CANCEL_ACCOUNT_ORDERS = 16, ///< uid
    PAY_INSURANCE = 17, ///< currency, value: the amount, transaction: the fund's own number
    LIQUIDATE = 18, ///< uid, symbol, value: the worst price, 0 for none
    DELEVERAGE = 19, ///< uid: the bankrupt account, symbol, value: the counterparty
    SNAPSHOT = 20,
    SET = 21, ///< text: `path=value`, a live setting; `path` alone, its value in force
    BALANCE = 22, ///< uid; 0: each currency's totals
    SESSIONS = 23,
    KICK = 24, ///< value: the session
    RELOAD_SESSIONS = 25,
    PROBE = 26,
    SWITCHOVER = 27,
    WITHDRAW_HOLD = 40, ///< uid, currency, value: the amount, transaction: the withdrawal id
    WITHDRAW_SETTLE = 41, ///< uid, transaction: the withdrawal id
    WITHDRAW_CANCEL = 42, ///< uid, transaction: the withdrawal id
    /// As ADJUST_BALANCE, but answered at once with ACCEPTED and a ticket.
    ADJUST_BALANCE_NOWAIT = 43,
    /// value: a ticket or an ACCEPTED request; transaction: wait in ms, 0 to poll.
    AWAIT_RESULT = 44,
    END_OF_DAY = 45, ///< symbol; value 1: every symbol
    AUCTION_START = 46, ///< symbol
    UNCROSS = 47, ///< symbol, value: 0 back to continuous trading, 1 stay in the auction
    VOLATILITY_HALT = 48, ///< symbol, value: bps (0 off), transaction: auction s, uid: reference s
    RELOAD_REFERENCE = 49,
    DELIST_SYMBOL = 50, ///< symbol
    HALT_ALL = 51,
    RESUME_ALL = 52,
};

/// Followed by `text_length` bytes of text.
struct AdminRequest {
    static constexpr Type kType = Type::ADMIN_REQUEST;
    std::uint64_t request = 0;
    AdminAction action = AdminAction::SNAPSHOT;
    std::uint16_t text_length = 0;
    std::int32_t symbol = 0;
    std::int64_t uid = 0;
    std::int64_t value = 0;
    std::int64_t transaction = 0;
    std::int32_t currency = 0;
    std::uint32_t operator_id = 0;
};

/// A long answer spans frames of one request, flagged kAdminMore; their texts concatenate.
inline constexpr std::uint16_t kAdminLast = 0;
inline constexpr std::uint16_t kAdminMore = 1;

struct AdminResult {
    static constexpr Type kType = Type::ADMIN_RESULT;
    std::uint64_t request = 0;
    std::int32_t result = 0;
    std::uint16_t text_length = 0;
    std::uint16_t flags = kAdminLast;
};

static_assert(sizeof(AdminRequest) == 48);
static_assert(sizeof(AdminResult) == 16);

inline constexpr std::size_t kMaxAdminText = 4'096;

template <class M>
std::size_t put_with_text(std::byte* out, M head, std::string_view text) noexcept {
    head.text_length = static_cast<std::uint16_t>(text.size());
    const Header header{.length =
                            static_cast<std::uint32_t>(sizeof(Header) + sizeof(M) + text.size()),
                        .type = static_cast<std::uint16_t>(M::kType)};
    std::memcpy(out, &header, sizeof(header));
    std::memcpy(out + sizeof(header), &head, sizeof(M));
    if (!text.empty()) {
        std::memcpy(out + sizeof(header) + sizeof(M), text.data(), text.size());
    }
    return header.length;
}

template <class M>
struct WithText {
    M head;
    std::string_view text;
};
template <class M>
[[nodiscard]] std::optional<WithText<M>> as_with_text(std::span<const std::byte> frame) noexcept {
    if (frame.size() < sizeof(Header) + sizeof(M)
        || header_of(frame.data()).type != static_cast<std::uint16_t>(M::kType)) {
        return std::nullopt;
    }
    WithText<M> out;
    std::memcpy(&out.head, frame.data() + sizeof(Header), sizeof(M));
    if (frame.size() != sizeof(Header) + sizeof(M) + out.head.text_length) {
        return std::nullopt;
    }
    out.text =
        std::string_view{reinterpret_cast<const char*>(frame.data()) + sizeof(Header) + sizeof(M),
                         out.head.text_length};
    return out;
}

} // namespace oeme::wire
