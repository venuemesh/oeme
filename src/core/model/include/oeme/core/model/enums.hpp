// SPDX-License-Identifier: Apache-2.0

#pragma once

// The numeric codes below appear on the wire and in the journal: they must not change.

#include <array>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <string_view>
#include <type_traits>

namespace oeme::core {

enum class OrderAction : std::int8_t {
    ASK = 0,
    BID = 1,
};

enum class OrderType : std::int8_t {
    GTC = 0,
    IOC = 1,
    /// `price` caps the total amount, not the price.
    IOC_BUDGET = 2,
    FOK = 3,
    FOK_BUDGET = 4,
    STOP_LIMIT = 5,
    STOP_MARKET = 6,
    /// An IOC capped at the edge of the dynamic band; refused for a symbol without a band.
    MARKET = 7,
};

[[nodiscard]] constexpr bool is_stop(OrderType type) noexcept {
    return type == OrderType::STOP_LIMIT || type == OrderType::STOP_MARKET;
}

enum class SymbolType : std::int8_t {
    CURRENCY_EXCHANGE_PAIR = 0,
    FUTURES_CONTRACT = 1,
    OPTION = 2, ///< reserved, not implemented
};

/// The codes are the sign multipliers themselves.
enum class PositionDirection : std::int8_t {
    LONG = 1,
    SHORT = -1,
    EMPTY = 0,
};

enum class UserStatus : std::int8_t {
    ACTIVE = 0,
    SUSPENDED = 1,
};

enum class AccountMode : std::int8_t {
    TRADE = 0,
    /// Counts every open order as filled when judging whether one could open a position.
    CLOSE_ONLY = 1,
    CANCEL_ONLY = 2,
};

/// Carried in the command's `order_type` field.
enum class BalanceAdjustmentType : std::int8_t {
    ADJUSTMENT = 0,
    SUSPEND = 1,
    INSURANCE = 2,
};

enum class MatcherEventType : std::int8_t {
    TRADE = 0,
    REJECT = 1,
    REDUCE = 2,
    BINARY_EVENT = 3,
    SELF_TRADE_CANCEL = 4,
    /// One type per side, since each side releases a different hold.
    MASS_CANCEL_ASK = 5,
    MASS_CANCEL_BID = 6,
    /// The events up to the next taker marker belong to this stop as the taker.
    STOP_ACTIVATED_ASK = 7,
    STOP_ACTIVATED_BID = 8,
    EXPIRED_ASK = 9,
    EXPIRED_BID = 10,
    /// A resting order as the taker of the one TRADE that follows; `size` is that trade's lots.
    UNCROSS_ASK = 11,
    UNCROSS_BID = 12,
    /// A halt or an auction's own end; `size` is the new SymbolStatus.
    STATUS_CHANGED = 13,
};

[[nodiscard]] constexpr bool is_removal(MatcherEventType type) noexcept {
    return type == MatcherEventType::MASS_CANCEL_ASK || type == MatcherEventType::MASS_CANCEL_BID
           || type == MatcherEventType::EXPIRED_ASK || type == MatcherEventType::EXPIRED_BID;
}

[[nodiscard]] constexpr bool removes_bid(MatcherEventType type) noexcept {
    return type == MatcherEventType::MASS_CANCEL_BID || type == MatcherEventType::EXPIRED_BID;
}

[[nodiscard]] constexpr bool is_stop_activation(MatcherEventType type) noexcept {
    return type == MatcherEventType::STOP_ACTIVATED_ASK
           || type == MatcherEventType::STOP_ACTIVATED_BID;
}

[[nodiscard]] constexpr bool is_uncross_fill(MatcherEventType type) noexcept {
    return type == MatcherEventType::UNCROSS_ASK || type == MatcherEventType::UNCROSS_BID;
}

[[nodiscard]] constexpr bool is_taker_marker(MatcherEventType type) noexcept {
    return is_stop_activation(type) || is_uncross_fill(type);
}

[[nodiscard]] constexpr bool ends_stretch(MatcherEventType type) noexcept {
    return is_taker_marker(type) || type == MatcherEventType::STATUS_CHANGED;
}

[[nodiscard]] constexpr OrderAction marker_side(MatcherEventType type) noexcept {
    return type == MatcherEventType::STOP_ACTIVATED_ASK || type == MatcherEventType::UNCROSS_ASK
               ? OrderAction::ASK
               : OrderAction::BID;
}

enum class RejectReason : std::int8_t {
    NONE = 0,
    UNFILLED = 1,
    SELF_TRADE = 2,
    DUPLICATE_ORDER_ID = 3,
    EXPIRED = 4,
    FILL_CONDITION = 5,
    UNSUPPORTED_ORDER_TYPE = 6,
    PRICE_OUTSIDE_BAND = 7,
    SYMBOL_HALTED = 8,
    POST_ONLY_WOULD_TRADE = 9,
    NO_REFERENCE_PRICE = 10,
    NOT_APPLIED = 11,
    /// Lots a replace took off an order that then traded as it moved.
    REPLACED = 12,
    BOOK_FULL = 13,
    AUCTION = 14,
};

enum class SizeIncreasePolicy : std::int8_t {
    LOSE_PRIORITY = 0,
    REJECT = 1,
};

/// HALTED, CLOSED and DELISTED refuse the same commands; DELISTED is never left.
enum class SymbolStatus : std::int8_t {
    TRADING = 0,
    HALTED = 1,
    CLOSED = 2,
    AUCTION = 3,
    DELISTED = 4,
};

enum class SelfTradePrevention : std::int8_t {
    VENUE = 0, ///< on an order: use the venue's mode
    OFF = 1,
    CANCEL_RESTING = 2,
    CANCEL_INCOMING = 3,
    CANCEL_BOTH = 4,
};

/// A venue mode of `VENUE` means `OFF`.
[[nodiscard]] constexpr SelfTradePrevention stp_mode(SelfTradePrevention order,
                                                     SelfTradePrevention venue) noexcept {
    const SelfTradePrevention mode = order != SelfTradePrevention::VENUE ? order : venue;
    return mode != SelfTradePrevention::VENUE ? mode : SelfTradePrevention::OFF;
}

[[nodiscard]] constexpr bool prevents(SelfTradePrevention mode) noexcept {
    return mode >= SelfTradePrevention::CANCEL_RESTING;
}

[[nodiscard]] constexpr bool cancels_resting(SelfTradePrevention mode) noexcept {
    return mode == SelfTradePrevention::CANCEL_RESTING || mode == SelfTradePrevention::CANCEL_BOTH;
}

[[nodiscard]] constexpr bool cancels_incoming(SelfTradePrevention mode) noexcept {
    return mode == SelfTradePrevention::CANCEL_INCOMING || mode == SelfTradePrevention::CANCEL_BOTH;
}

/// Code 1 is unused.
enum class OrderBookImplType : std::int8_t {
    NAIVE = 0,
    DIRECT = 2,
};

enum class CoreWaitStrategy : std::int8_t {
    BUSY_SPIN = 0,
    YIELDING = 1,
    BLOCKING = 2,
    /// Never waits: the R2 barrier is satisfied by construction.
    SECOND_STEP_NO_WAIT = 3,
};

/// RESERVED_COMPRESSED never reaches the pipeline: it marks an LZ4 block in the journal.
enum class OrderCommandType : std::int8_t {
    PLACE_ORDER = 1,
    CANCEL_ORDER = 2,
    MOVE_ORDER = 3,
    REDUCE_ORDER = 4,
    CANCEL_ALL_ORDERS = 5,
    ORDER_BOOK_REQUEST = 6,
    SET_MARK_PRICE = 7,
    /// Closes a breached position; `price` is an optional worst price.
    LIQUIDATE = 8,
    TIME_TICK = 9,
    ADD_USER = 10,
    BALANCE_ADJUSTMENT = 11,
    SUSPEND_USER = 12,
    RESUME_USER = 13,
    /// `size` is the new matching shard of `symbol`.
    MOVE_SYMBOL = 14,
    /// `size` is the SymbolStatus.
    SET_SYMBOL_STATUS = 15,
    INCREASE_ORDER = 16,
    /// `size` is a signed change; a pure reduction at the same price keeps the place.
    REPLACE_ORDER = 17,
    /// Every symbol; events carry the symbol in `section`.
    CANCEL_ACCOUNT_ORDERS = 18,
    CANCEL_SYMBOL_ORDERS = 19,
    /// Class in `size`; class 0 has no limits.
    SET_ACCOUNT_CLASS = 20,
    /// Rules of class `symbol`: `order_id` group mask, `size` order limit, `price` position limit,
    /// `reserve_bid_price` mode.
    SET_ACCOUNT_CLASS_RULES = 21,
    /// Bankrupt `uid` against account `order_id`, off the book, at `uid`'s bankruptcy price.
    DELEVERAGE = 22,
    /// `price`: rate in 1e-8 of the mark, longs pay if positive; `order_id`: increasing number.
    FUNDING = 23,
    /// Cancels every order in `symbol` and closes its book and positions at `price`.
    SETTLE_SYMBOL = 24,
    /// Amount `price` of currency `symbol`, id `order_id` (increasing per user). R1 writes,
    /// unjournaled, the balance after into `size` and the holds into `reserve_bid_price`.
    WITHDRAW_HOLD = 35,
    /// Hold `order_id`; R1 writes its currency to `symbol`, amount to `price`, rest as for a hold.
    WITHDRAW_SETTLE = 36,
    /// Returns hold `order_id` to the balance; R1 writes as for a settlement.
    WITHDRAW_CANCEL = 37,
    END_OF_DAY = 25,
    /// `size` is the status after the uncross, TRADING or AUCTION.
    UNCROSS = 30,
    /// `price` basis points from the reference, 0 for off; `size` auction length in ns of book
    /// time; `order_id` reference refresh period in ns, 0 for only at an uncross.
    SET_VOLATILITY_HALT = 31,
    BINARY_DATA_QUERY = 90,
    BINARY_DATA_COMMAND = 91,
    PERSIST_STATE_MATCHING = 110,
    PERSIST_STATE_RISK = 111,
    GROUPING_CONTROL = 118,
    NOP = 120,
    RESET = 124,
    SHUTDOWN_SIGNAL = 127,
    RESERVED_COMPRESSED = -1,
};

/// Codes below -10000 are reserved for gateways and never produced by the core.
enum class CommandResultCode : std::int32_t {
    NEW = 0,
    VALID_FOR_MATCHING_ENGINE = 1,
    SUCCESS = 100,
    ACCEPTED = 110,

    AUTH_INVALID_USER = -1001,
    AUTH_TOKEN_EXPIRED = -1002,
    AUTH_COMMAND_NOT_PERMITTED = -1003,

    INVALID_SYMBOL = -1201,
    INVALID_PRICE_STEP = -1202,
    UNSUPPORTED_SYMBOL_TYPE = -1203,
    INVALID_ORDER_SIZE = -1204,
    INVALID_ORDER_PRICE = -1205,
    INVALID_ORDER_TYPE = -1206,
    ORDER_AMOUNT_OVERFLOW = -1207,
    PRICE_OUTSIDE_BAND = -1208,
    ORDER_NOTIONAL_OVER_LIMIT = -1209,

    RISK_NSF = -2001,
    RISK_INVALID_RESERVE_BID_PRICE = -2002,
    RISK_ASK_PRICE_LOWER_THAN_FEE = -2003,
    RISK_MARGIN_TRADING_DISABLED = -2004,
    RISK_LIQUIDATION_NOT_REQUIRED = -2005,
    RISK_NO_MARK_PRICE = -2006,
    RISK_SYMBOL_NOT_PERMITTED = -2007,
    RISK_ACCOUNT_CANCEL_ONLY = -2008,
    RISK_ACCOUNT_CLOSE_ONLY = -2009,
    RISK_TOO_MANY_OPEN_ORDERS = -2010,
    RISK_POSITION_LIMIT = -2011,
    RISK_INVALID_ACCOUNT_CLASS = -2012,
    RISK_NO_COUNTERPARTY = -2013,
    /// Also a reduce-only order in a spot symbol.
    RISK_REDUCE_ONLY = -2030,

    MATCHING_UNKNOWN_ORDER_ID = -3002,
    MATCHING_UNSUPPORTED_COMMAND = -3004,
    MATCHING_INVALID_ORDER_BOOK_ID = -3005,
    MATCHING_INVALID_SHARD = -3006,
    MATCHING_SYMBOL_HALTED = -3007,
    MATCHING_POST_ONLY_WOULD_TRADE = -3008,
    MATCHING_SIZE_INCREASE_REFUSED = -3009,
    MATCHING_ORDER_MISMATCH = -3010,
    MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT = -3041,
    MATCHING_REDUCE_FAILED_WRONG_SIZE = -3051,

    USER_MGMT_USER_ALREADY_EXISTS = -4001,
    USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME = -4101,
    USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY = -4102,
    USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF = -4103,
    USER_MGMT_NON_ZERO_ACCOUNT_BALANCE = -4104,
    USER_MGMT_UNKNOWN_WITHDRAWAL = -4105,
    USER_MGMT_INVALID_AMOUNT = -4106,
    USER_MGMT_USER_NOT_SUSPENDABLE_HAS_POSITIONS = -4130,
    USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS = -4131,
    USER_MGMT_USER_NOT_SUSPENDED = -4132,
    USER_MGMT_USER_ALREADY_SUSPENDED = -4133,
    USER_MGMT_USER_SUSPENDED = -4134,
    USER_MGMT_USER_NOT_FOUND = -4201,

    SYMBOL_MGMT_SYMBOL_ALREADY_EXISTS = -5001,
    SYMBOL_MGMT_INVALID_STATUS = -5002,
    SYMBOL_MGMT_INVALID_RULE = -5003,

    /// A resent command: not executed again, and its first outcome is not known.
    SESSION_DUPLICATE_OUTCOME_UNKNOWN = -6001,

    BINARY_COMMAND_FAILED = -8001,
    REPORT_QUERY_UNKNOWN_TYPE = -8003,
    STATE_PERSIST_RISK_ENGINE_FAILED = -8010,
    STATE_PERSIST_MATCHING_ENGINE_FAILED = -8020,

    DROP = -9999,
};

enum class FeeMode : std::int8_t {
    PER_LOT = 0,
    /// Rounded up per lot towards the venue, rebates too.
    BPS = 1,
};

namespace order_flags {
/// Checked at placement with every open order of its side counted as filled.
inline constexpr std::uint8_t kReduceOnly = 1;
inline constexpr std::uint8_t kDay = 2;
/// Stops only: `stop_price` is the trailing distance.
inline constexpr std::uint8_t kTrailing = 4;
inline constexpr std::uint8_t kMarkTrigger = 8;
inline constexpr std::uint8_t kKnown = 15;
/// The flags a resting order keeps; a stop keeps them all.
inline constexpr std::uint8_t kResting = kReduceOnly | kDay;
} // namespace order_flags

/// `code` repeats the enumerator on purpose, so a test catches a typo in either.
template <typename E>
struct EnumEntry {
    E value;
    std::underlying_type_t<E> code;
    std::string_view name;
};

template <typename E>
struct EnumTraits;

#define OEME_ENUM_TRAITS(Enum, ...)                                                                \
    template <>                                                                                    \
    struct EnumTraits<Enum> {                                                                      \
        static constexpr std::string_view enum_name = #Enum;                                       \
        static constexpr auto entries = std::to_array<EnumEntry<Enum>>({__VA_ARGS__});             \
    }

OEME_ENUM_TRAITS(OrderAction, {OrderAction::ASK, 0, "ASK"}, {OrderAction::BID, 1, "BID"});

OEME_ENUM_TRAITS(OrderType,
                 {OrderType::GTC, 0, "GTC"},
                 {OrderType::IOC, 1, "IOC"},
                 {OrderType::IOC_BUDGET, 2, "IOC_BUDGET"},
                 {OrderType::FOK, 3, "FOK"},
                 {OrderType::FOK_BUDGET, 4, "FOK_BUDGET"},
                 {OrderType::STOP_LIMIT, 5, "STOP_LIMIT"},
                 {OrderType::STOP_MARKET, 6, "STOP_MARKET"},
                 {OrderType::MARKET, 7, "MARKET"});

OEME_ENUM_TRAITS(SymbolType,
                 {SymbolType::CURRENCY_EXCHANGE_PAIR, 0, "CURRENCY_EXCHANGE_PAIR"},
                 {SymbolType::FUTURES_CONTRACT, 1, "FUTURES_CONTRACT"},
                 {SymbolType::OPTION, 2, "OPTION"});

OEME_ENUM_TRAITS(PositionDirection,
                 {PositionDirection::LONG, 1, "LONG"},
                 {PositionDirection::SHORT, -1, "SHORT"},
                 {PositionDirection::EMPTY, 0, "EMPTY"});

OEME_ENUM_TRAITS(UserStatus,
                 {UserStatus::ACTIVE, 0, "ACTIVE"},
                 {UserStatus::SUSPENDED, 1, "SUSPENDED"});

OEME_ENUM_TRAITS(AccountMode,
                 {AccountMode::TRADE, 0, "TRADE"},
                 {AccountMode::CLOSE_ONLY, 1, "CLOSE_ONLY"},
                 {AccountMode::CANCEL_ONLY, 2, "CANCEL_ONLY"});

OEME_ENUM_TRAITS(BalanceAdjustmentType,
                 {BalanceAdjustmentType::ADJUSTMENT, 0, "ADJUSTMENT"},
                 {BalanceAdjustmentType::SUSPEND, 1, "SUSPEND"},
                 {BalanceAdjustmentType::INSURANCE, 2, "INSURANCE"});

OEME_ENUM_TRAITS(MatcherEventType,
                 {MatcherEventType::TRADE, 0, "TRADE"},
                 {MatcherEventType::REJECT, 1, "REJECT"},
                 {MatcherEventType::REDUCE, 2, "REDUCE"},
                 {MatcherEventType::BINARY_EVENT, 3, "BINARY_EVENT"},
                 {MatcherEventType::SELF_TRADE_CANCEL, 4, "SELF_TRADE_CANCEL"},
                 {MatcherEventType::MASS_CANCEL_ASK, 5, "MASS_CANCEL_ASK"},
                 {MatcherEventType::MASS_CANCEL_BID, 6, "MASS_CANCEL_BID"},
                 {MatcherEventType::STOP_ACTIVATED_ASK, 7, "STOP_ACTIVATED_ASK"},
                 {MatcherEventType::STOP_ACTIVATED_BID, 8, "STOP_ACTIVATED_BID"},
                 {MatcherEventType::EXPIRED_ASK, 9, "EXPIRED_ASK"},
                 {MatcherEventType::EXPIRED_BID, 10, "EXPIRED_BID"},
                 {MatcherEventType::UNCROSS_ASK, 11, "UNCROSS_ASK"},
                 {MatcherEventType::UNCROSS_BID, 12, "UNCROSS_BID"},
                 {MatcherEventType::STATUS_CHANGED, 13, "STATUS_CHANGED"});

OEME_ENUM_TRAITS(RejectReason,
                 {RejectReason::NONE, 0, "NONE"},
                 {RejectReason::UNFILLED, 1, "UNFILLED"},
                 {RejectReason::SELF_TRADE, 2, "SELF_TRADE"},
                 {RejectReason::DUPLICATE_ORDER_ID, 3, "DUPLICATE_ORDER_ID"},
                 {RejectReason::EXPIRED, 4, "EXPIRED"},
                 {RejectReason::FILL_CONDITION, 5, "FILL_CONDITION"},
                 {RejectReason::UNSUPPORTED_ORDER_TYPE, 6, "UNSUPPORTED_ORDER_TYPE"},
                 {RejectReason::PRICE_OUTSIDE_BAND, 7, "PRICE_OUTSIDE_BAND"},
                 {RejectReason::SYMBOL_HALTED, 8, "SYMBOL_HALTED"},
                 {RejectReason::POST_ONLY_WOULD_TRADE, 9, "POST_ONLY_WOULD_TRADE"},
                 {RejectReason::NO_REFERENCE_PRICE, 10, "NO_REFERENCE_PRICE"},
                 {RejectReason::NOT_APPLIED, 11, "NOT_APPLIED"},
                 {RejectReason::REPLACED, 12, "REPLACED"},
                 {RejectReason::BOOK_FULL, 13, "BOOK_FULL"},
                 {RejectReason::AUCTION, 14, "AUCTION"});

OEME_ENUM_TRAITS(SizeIncreasePolicy,
                 {SizeIncreasePolicy::LOSE_PRIORITY, 0, "LOSE_PRIORITY"},
                 {SizeIncreasePolicy::REJECT, 1, "REJECT"});

OEME_ENUM_TRAITS(SelfTradePrevention,
                 {SelfTradePrevention::VENUE, 0, "VENUE"},
                 {SelfTradePrevention::OFF, 1, "OFF"},
                 {SelfTradePrevention::CANCEL_RESTING, 2, "CANCEL_RESTING"},
                 {SelfTradePrevention::CANCEL_INCOMING, 3, "CANCEL_INCOMING"},
                 {SelfTradePrevention::CANCEL_BOTH, 4, "CANCEL_BOTH"});

OEME_ENUM_TRAITS(SymbolStatus,
                 {SymbolStatus::TRADING, 0, "TRADING"},
                 {SymbolStatus::HALTED, 1, "HALTED"},
                 {SymbolStatus::CLOSED, 2, "CLOSED"},
                 {SymbolStatus::AUCTION, 3, "AUCTION"},
                 {SymbolStatus::DELISTED, 4, "DELISTED"});

OEME_ENUM_TRAITS(OrderBookImplType,
                 {OrderBookImplType::NAIVE, 0, "NAIVE"},
                 {OrderBookImplType::DIRECT, 2, "DIRECT"});

OEME_ENUM_TRAITS(CoreWaitStrategy,
                 {CoreWaitStrategy::BUSY_SPIN, 0, "BUSY_SPIN"},
                 {CoreWaitStrategy::YIELDING, 1, "YIELDING"},
                 {CoreWaitStrategy::BLOCKING, 2, "BLOCKING"},
                 {CoreWaitStrategy::SECOND_STEP_NO_WAIT, 3, "SECOND_STEP_NO_WAIT"});

OEME_ENUM_TRAITS(OrderCommandType,
                 {OrderCommandType::PLACE_ORDER, 1, "PLACE_ORDER"},
                 {OrderCommandType::CANCEL_ORDER, 2, "CANCEL_ORDER"},
                 {OrderCommandType::MOVE_ORDER, 3, "MOVE_ORDER"},
                 {OrderCommandType::REDUCE_ORDER, 4, "REDUCE_ORDER"},
                 {OrderCommandType::CANCEL_ALL_ORDERS, 5, "CANCEL_ALL_ORDERS"},
                 {OrderCommandType::ORDER_BOOK_REQUEST, 6, "ORDER_BOOK_REQUEST"},
                 {OrderCommandType::SET_MARK_PRICE, 7, "SET_MARK_PRICE"},
                 {OrderCommandType::LIQUIDATE, 8, "LIQUIDATE"},
                 {OrderCommandType::TIME_TICK, 9, "TIME_TICK"},
                 {OrderCommandType::ADD_USER, 10, "ADD_USER"},
                 {OrderCommandType::BALANCE_ADJUSTMENT, 11, "BALANCE_ADJUSTMENT"},
                 {OrderCommandType::SUSPEND_USER, 12, "SUSPEND_USER"},
                 {OrderCommandType::RESUME_USER, 13, "RESUME_USER"},
                 {OrderCommandType::MOVE_SYMBOL, 14, "MOVE_SYMBOL"},
                 {OrderCommandType::SET_SYMBOL_STATUS, 15, "SET_SYMBOL_STATUS"},
                 {OrderCommandType::INCREASE_ORDER, 16, "INCREASE_ORDER"},
                 {OrderCommandType::REPLACE_ORDER, 17, "REPLACE_ORDER"},
                 {OrderCommandType::CANCEL_ACCOUNT_ORDERS, 18, "CANCEL_ACCOUNT_ORDERS"},
                 {OrderCommandType::CANCEL_SYMBOL_ORDERS, 19, "CANCEL_SYMBOL_ORDERS"},
                 {OrderCommandType::SET_ACCOUNT_CLASS, 20, "SET_ACCOUNT_CLASS"},
                 {OrderCommandType::SET_ACCOUNT_CLASS_RULES, 21, "SET_ACCOUNT_CLASS_RULES"},
                 {OrderCommandType::DELEVERAGE, 22, "DELEVERAGE"},
                 {OrderCommandType::FUNDING, 23, "FUNDING"},
                 {OrderCommandType::SETTLE_SYMBOL, 24, "SETTLE_SYMBOL"},
                 {OrderCommandType::WITHDRAW_HOLD, 35, "WITHDRAW_HOLD"},
                 {OrderCommandType::WITHDRAW_SETTLE, 36, "WITHDRAW_SETTLE"},
                 {OrderCommandType::WITHDRAW_CANCEL, 37, "WITHDRAW_CANCEL"},
                 {OrderCommandType::END_OF_DAY, 25, "END_OF_DAY"},
                 {OrderCommandType::UNCROSS, 30, "UNCROSS"},
                 {OrderCommandType::SET_VOLATILITY_HALT, 31, "SET_VOLATILITY_HALT"},
                 {OrderCommandType::BINARY_DATA_QUERY, 90, "BINARY_DATA_QUERY"},
                 {OrderCommandType::BINARY_DATA_COMMAND, 91, "BINARY_DATA_COMMAND"},
                 {OrderCommandType::PERSIST_STATE_MATCHING, 110, "PERSIST_STATE_MATCHING"},
                 {OrderCommandType::PERSIST_STATE_RISK, 111, "PERSIST_STATE_RISK"},
                 {OrderCommandType::GROUPING_CONTROL, 118, "GROUPING_CONTROL"},
                 {OrderCommandType::NOP, 120, "NOP"},
                 {OrderCommandType::RESET, 124, "RESET"},
                 {OrderCommandType::SHUTDOWN_SIGNAL, 127, "SHUTDOWN_SIGNAL"},
                 {OrderCommandType::RESERVED_COMPRESSED, -1, "RESERVED_COMPRESSED"});

OEME_ENUM_TRAITS(
    CommandResultCode,
    {CommandResultCode::NEW, 0, "NEW"},
    {CommandResultCode::VALID_FOR_MATCHING_ENGINE, 1, "VALID_FOR_MATCHING_ENGINE"},
    {CommandResultCode::SUCCESS, 100, "SUCCESS"},
    {CommandResultCode::ACCEPTED, 110, "ACCEPTED"},
    {CommandResultCode::AUTH_INVALID_USER, -1001, "AUTH_INVALID_USER"},
    {CommandResultCode::AUTH_TOKEN_EXPIRED, -1002, "AUTH_TOKEN_EXPIRED"},
    {CommandResultCode::AUTH_COMMAND_NOT_PERMITTED, -1003, "AUTH_COMMAND_NOT_PERMITTED"},
    {CommandResultCode::INVALID_SYMBOL, -1201, "INVALID_SYMBOL"},
    {CommandResultCode::INVALID_PRICE_STEP, -1202, "INVALID_PRICE_STEP"},
    {CommandResultCode::UNSUPPORTED_SYMBOL_TYPE, -1203, "UNSUPPORTED_SYMBOL_TYPE"},
    {CommandResultCode::INVALID_ORDER_SIZE, -1204, "INVALID_ORDER_SIZE"},
    {CommandResultCode::INVALID_ORDER_PRICE, -1205, "INVALID_ORDER_PRICE"},
    {CommandResultCode::INVALID_ORDER_TYPE, -1206, "INVALID_ORDER_TYPE"},
    {CommandResultCode::ORDER_AMOUNT_OVERFLOW, -1207, "ORDER_AMOUNT_OVERFLOW"},
    {CommandResultCode::PRICE_OUTSIDE_BAND, -1208, "PRICE_OUTSIDE_BAND"},
    {CommandResultCode::ORDER_NOTIONAL_OVER_LIMIT, -1209, "ORDER_NOTIONAL_OVER_LIMIT"},
    {CommandResultCode::RISK_NSF, -2001, "RISK_NSF"},
    {CommandResultCode::RISK_INVALID_RESERVE_BID_PRICE, -2002, "RISK_INVALID_RESERVE_BID_PRICE"},
    {CommandResultCode::RISK_ASK_PRICE_LOWER_THAN_FEE, -2003, "RISK_ASK_PRICE_LOWER_THAN_FEE"},
    {CommandResultCode::RISK_MARGIN_TRADING_DISABLED, -2004, "RISK_MARGIN_TRADING_DISABLED"},
    {CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED, -2005, "RISK_LIQUIDATION_NOT_REQUIRED"},
    {CommandResultCode::RISK_NO_MARK_PRICE, -2006, "RISK_NO_MARK_PRICE"},
    {CommandResultCode::RISK_SYMBOL_NOT_PERMITTED, -2007, "RISK_SYMBOL_NOT_PERMITTED"},
    {CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY, -2008, "RISK_ACCOUNT_CANCEL_ONLY"},
    {CommandResultCode::RISK_ACCOUNT_CLOSE_ONLY, -2009, "RISK_ACCOUNT_CLOSE_ONLY"},
    {CommandResultCode::RISK_TOO_MANY_OPEN_ORDERS, -2010, "RISK_TOO_MANY_OPEN_ORDERS"},
    {CommandResultCode::RISK_POSITION_LIMIT, -2011, "RISK_POSITION_LIMIT"},
    {CommandResultCode::RISK_INVALID_ACCOUNT_CLASS, -2012, "RISK_INVALID_ACCOUNT_CLASS"},
    {CommandResultCode::RISK_NO_COUNTERPARTY, -2013, "RISK_NO_COUNTERPARTY"},
    {CommandResultCode::RISK_REDUCE_ONLY, -2030, "RISK_REDUCE_ONLY"},
    {CommandResultCode::MATCHING_UNKNOWN_ORDER_ID, -3002, "MATCHING_UNKNOWN_ORDER_ID"},
    {CommandResultCode::MATCHING_UNSUPPORTED_COMMAND, -3004, "MATCHING_UNSUPPORTED_COMMAND"},
    {CommandResultCode::MATCHING_INVALID_ORDER_BOOK_ID, -3005, "MATCHING_INVALID_ORDER_BOOK_ID"},
    {CommandResultCode::MATCHING_INVALID_SHARD, -3006, "MATCHING_INVALID_SHARD"},
    {CommandResultCode::MATCHING_SYMBOL_HALTED, -3007, "MATCHING_SYMBOL_HALTED"},
    {CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE, -3008, "MATCHING_POST_ONLY_WOULD_TRADE"},
    {CommandResultCode::MATCHING_SIZE_INCREASE_REFUSED, -3009, "MATCHING_SIZE_INCREASE_REFUSED"},
    {CommandResultCode::MATCHING_ORDER_MISMATCH, -3010, "MATCHING_ORDER_MISMATCH"},
    {CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT, -3041,
     "MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT"},
    {CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE, -3051,
     "MATCHING_REDUCE_FAILED_WRONG_SIZE"},
    {CommandResultCode::USER_MGMT_USER_ALREADY_EXISTS, -4001, "USER_MGMT_USER_ALREADY_EXISTS"},
    {CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME, -4101,
     "USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME"},
    {CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY, -4102,
     "USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY"},
    {CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF, -4103,
     "USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF"},
    {CommandResultCode::USER_MGMT_NON_ZERO_ACCOUNT_BALANCE, -4104,
     "USER_MGMT_NON_ZERO_ACCOUNT_BALANCE"},
    {CommandResultCode::USER_MGMT_UNKNOWN_WITHDRAWAL, -4105, "USER_MGMT_UNKNOWN_WITHDRAWAL"},
    {CommandResultCode::USER_MGMT_INVALID_AMOUNT, -4106, "USER_MGMT_INVALID_AMOUNT"},
    {CommandResultCode::USER_MGMT_USER_NOT_SUSPENDABLE_HAS_POSITIONS, -4130,
     "USER_MGMT_USER_NOT_SUSPENDABLE_HAS_POSITIONS"},
    {CommandResultCode::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS, -4131,
     "USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS"},
    {CommandResultCode::USER_MGMT_USER_NOT_SUSPENDED, -4132, "USER_MGMT_USER_NOT_SUSPENDED"},
    {CommandResultCode::USER_MGMT_USER_ALREADY_SUSPENDED, -4133,
     "USER_MGMT_USER_ALREADY_SUSPENDED"},
    {CommandResultCode::USER_MGMT_USER_SUSPENDED, -4134, "USER_MGMT_USER_SUSPENDED"},
    {CommandResultCode::USER_MGMT_USER_NOT_FOUND, -4201, "USER_MGMT_USER_NOT_FOUND"},
    {CommandResultCode::SYMBOL_MGMT_SYMBOL_ALREADY_EXISTS, -5001,
     "SYMBOL_MGMT_SYMBOL_ALREADY_EXISTS"},
    {CommandResultCode::SYMBOL_MGMT_INVALID_STATUS, -5002, "SYMBOL_MGMT_INVALID_STATUS"},
    {CommandResultCode::SYMBOL_MGMT_INVALID_RULE, -5003, "SYMBOL_MGMT_INVALID_RULE"},
    {CommandResultCode::SESSION_DUPLICATE_OUTCOME_UNKNOWN, -6001,
     "SESSION_DUPLICATE_OUTCOME_UNKNOWN"},
    {CommandResultCode::BINARY_COMMAND_FAILED, -8001, "BINARY_COMMAND_FAILED"},
    {CommandResultCode::REPORT_QUERY_UNKNOWN_TYPE, -8003, "REPORT_QUERY_UNKNOWN_TYPE"},
    {CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED, -8010,
     "STATE_PERSIST_RISK_ENGINE_FAILED"},
    {CommandResultCode::STATE_PERSIST_MATCHING_ENGINE_FAILED, -8020,
     "STATE_PERSIST_MATCHING_ENGINE_FAILED"},
    {CommandResultCode::DROP, -9999, "DROP"});

OEME_ENUM_TRAITS(FeeMode, {FeeMode::PER_LOT, 0, "PER_LOT"}, {FeeMode::BPS, 1, "BPS"});

#undef OEME_ENUM_TRAITS

template <typename E>
[[nodiscard]] constexpr std::underlying_type_t<E> to_code(E value) noexcept {
    return static_cast<std::underlying_type_t<E>>(value);
}

template <typename E>
[[nodiscard]] constexpr std::optional<E> from_code(std::underlying_type_t<E> code) noexcept {
    for (const auto& entry : EnumTraits<E>::entries) {
        if (entry.code == code) {
            return entry.value;
        }
    }
    return std::nullopt;
}

template <typename E>
[[nodiscard]] constexpr std::string_view name(E value) noexcept {
    for (const auto& entry : EnumTraits<E>::entries) {
        if (entry.value == value) {
            return entry.name;
        }
    }
    return "<unknown>";
}

constexpr OrderAction opposite(OrderAction action) noexcept {
    return action == OrderAction::ASK ? OrderAction::BID : OrderAction::ASK;
}

constexpr PositionDirection direction_of(OrderAction action) noexcept {
    return action == OrderAction::BID ? PositionDirection::LONG : PositionDirection::SHORT;
}

constexpr std::int64_t multiplier(PositionDirection direction) noexcept {
    return static_cast<std::int64_t>(to_code(direction));
}

constexpr bool is_mutating(OrderCommandType type) noexcept {
    switch (type) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::SET_MARK_PRICE:
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
    case OrderCommandType::FUNDING:
    case OrderCommandType::SETTLE_SYMBOL:
    case OrderCommandType::END_OF_DAY:
    case OrderCommandType::UNCROSS:
    case OrderCommandType::SET_VOLATILITY_HALT:
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::ADD_USER:
    case OrderCommandType::BALANCE_ADJUSTMENT:
    case OrderCommandType::WITHDRAW_HOLD:
    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
    case OrderCommandType::MOVE_SYMBOL:
    case OrderCommandType::SET_SYMBOL_STATUS:
    case OrderCommandType::SET_ACCOUNT_CLASS:
    case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
    case OrderCommandType::BINARY_DATA_COMMAND:
    case OrderCommandType::PERSIST_STATE_MATCHING:
    case OrderCommandType::PERSIST_STATE_RISK:
    case OrderCommandType::RESET:
        return true;
    case OrderCommandType::ORDER_BOOK_REQUEST:
    case OrderCommandType::BINARY_DATA_QUERY:
    case OrderCommandType::GROUPING_CONTROL:
    case OrderCommandType::NOP:
    case OrderCommandType::SHUTDOWN_SIGNAL:
    case OrderCommandType::RESERVED_COMPRESSED:
        return false;
    }
    return false;
}

enum class CommandSource : std::int8_t {
    CLIENT = 0,
    SERVICE = 1,
    CLOCK = 2,
    CORE = 3,
};

/// An unknown code is CORE, so that no entry takes it.
constexpr CommandSource command_source(OrderCommandType type) noexcept {
    switch (type) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
    case OrderCommandType::ORDER_BOOK_REQUEST:
        return CommandSource::CLIENT;
    case OrderCommandType::SET_MARK_PRICE:
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
    case OrderCommandType::FUNDING:
    case OrderCommandType::SETTLE_SYMBOL:
    case OrderCommandType::END_OF_DAY:
    case OrderCommandType::UNCROSS:
    case OrderCommandType::SET_VOLATILITY_HALT:
    case OrderCommandType::ADD_USER:
    case OrderCommandType::BALANCE_ADJUSTMENT:
    case OrderCommandType::WITHDRAW_HOLD:
    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
    case OrderCommandType::MOVE_SYMBOL:
    case OrderCommandType::SET_SYMBOL_STATUS:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::SET_ACCOUNT_CLASS:
    case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
    case OrderCommandType::BINARY_DATA_QUERY:
    case OrderCommandType::BINARY_DATA_COMMAND:
    case OrderCommandType::GROUPING_CONTROL:
    case OrderCommandType::NOP:
    case OrderCommandType::RESET:
        return CommandSource::SERVICE;
    case OrderCommandType::TIME_TICK:
        return CommandSource::CLOCK;
    case OrderCommandType::PERSIST_STATE_MATCHING:
    case OrderCommandType::PERSIST_STATE_RISK:
    case OrderCommandType::SHUTDOWN_SIGNAL:
    case OrderCommandType::RESERVED_COMPRESSED:
        return CommandSource::CORE;
    }
    return CommandSource::CORE;
}

constexpr bool is_funds_movement(OrderCommandType type) noexcept {
    return type == OrderCommandType::BALANCE_ADJUSTMENT || type == OrderCommandType::WITHDRAW_HOLD
           || type == OrderCommandType::WITHDRAW_SETTLE
           || type == OrderCommandType::WITHDRAW_CANCEL;
}

constexpr bool client_may_send(OrderCommandType type) noexcept {
    return command_source(type) == CommandSource::CLIENT;
}

constexpr bool service_may_send(OrderCommandType type) noexcept {
    const CommandSource source = command_source(type);
    return source == CommandSource::CLIENT || source == CommandSource::SERVICE;
}

constexpr bool is_success_like(CommandResultCode code) noexcept {
    return code == CommandResultCode::SUCCESS || code == CommandResultCode::ACCEPTED;
}

constexpr CommandResultCode merge_to_first_failed(
    std::initializer_list<CommandResultCode> codes) noexcept {
    for (const CommandResultCode code : codes) {
        if (!is_success_like(code)) {
            return code;
        }
    }
    for (const CommandResultCode code : codes) {
        if (code == CommandResultCode::SUCCESS) {
            return CommandResultCode::SUCCESS;
        }
    }
    return CommandResultCode::ACCEPTED;
}

} // namespace oeme::core
