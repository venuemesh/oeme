// SPDX-License-Identifier: Apache-2.0
#pragma once

/// Each body is copied as its struct, so none may hold padding.

#include "oeme/wire/frame.hpp"

#include <array>
#include <cstdint>
#include <string_view>

namespace oeme::wire {

enum class Type : std::uint16_t {
    HEARTBEAT = 3,
    LOGIN = 1,
    LOGOUT = 2,
    RESEND = 4,
    NEW_ORDER = 10,
    CANCEL = 11,
    MOVE = 12,
    REDUCE = 13,
    REPLACE = 14,
    INCREASE = 15,
    CANCEL_ALL = 16,
    STATE_REQUEST = 17,
    HISTORY_REQUEST = 18,
    CHALLENGE = 100,
    LOGIN_ACCEPTED = 101,
    LOGIN_REJECTED = 102,
    LOGGED_OUT = 103,
    ACK = 110,
    FILL = 112,
    ORDER_DONE = 113,
    TRIGGERED = 114,
    ORDER_STATUS = 115,
    BALANCE = 116,
    POSITION = 117,
    REQUEST_DONE = 118,
    FUNDS_MOVEMENT = 119,
    WITHDRAWAL = 120,
    SUBSCRIBE = 201,
    UNSUBSCRIBE = 202,
    REPLAY_TRADES = 203,
    RETRANSMIT = 204,
    BOOK_SNAPSHOT = 210,
    BATCH = 211,
    SUBSCRIBE_REJECTED = 212,
    FEED_HELLO = 213,
    TRADE_REPLAY = 214,
    REPLAY_DONE = 215,
    RETRANSMIT_DONE = 216,
    STATISTICS = 217,
    ADMIN_REQUEST = 301,
    ADMIN_RESULT = 302,
};

using Key = std::array<std::uint8_t, 32>;

/// An order's id is its session's number above the client's 40-bit order id.
inline constexpr unsigned kClientIdBits = 40;
inline constexpr std::int64_t kMaxClientOrderId = (std::int64_t{1} << kClientIdBits) - 1;
inline constexpr std::uint32_t kMaxSession = (1U << 22) - 1;

[[nodiscard]] constexpr std::int64_t order_id_of(std::uint32_t session,
                                                 std::int64_t cl_ord_id) noexcept {
    return static_cast<std::int64_t>(std::uint64_t{session} << kClientIdBits) | cl_ord_id;
}
[[nodiscard]] constexpr std::uint32_t session_of(std::int64_t order_id) noexcept {
    return static_cast<std::uint32_t>(static_cast<std::uint64_t>(order_id) >> kClientIdBits);
}
[[nodiscard]] constexpr std::int64_t client_order_id_of(std::int64_t order_id) noexcept {
    return order_id & kMaxClientOrderId;
}

inline constexpr std::uint8_t kAsk = 0;
inline constexpr std::uint8_t kBid = 1;
inline constexpr std::uint8_t kGtc = 0;
inline constexpr std::uint8_t kIoc = 1;
inline constexpr std::uint8_t kFokBudget = 4;
inline constexpr std::uint8_t kStopLimit = 5;
inline constexpr std::uint8_t kStopMarket = 6;

struct Heartbeat {
    static constexpr Type kType = Type::HEARTBEAT;
    std::uint64_t out_seq = 0; ///< the gateway's last message sent; 0 from a client
};

/// A fresh nonce per connection, so a login seen on the wire fails on any other connection.
struct Challenge {
    static constexpr Type kType = Type::CHALLENGE;
    std::array<std::uint8_t, 32> nonce{};
};

/// Capability bits: asked in LOGIN, granted in LOGIN_ACCEPTED's `flags` from bit 16.
inline constexpr std::uint16_t kKnownCapabilities = 0;
inline constexpr unsigned kCapabilitiesShift = 16;

struct Login {
    static constexpr Type kType = Type::LOGIN;
    std::uint16_t version = kVersion;
    std::uint16_t capabilities = 0;
    std::uint32_t session = 0;
    Key proof{}; ///< `login_proof` of the session's key; the key itself never crosses the wire
    std::uint64_t last_seen = 0; ///< the highest out_seq the client holds
};

/// The gateway stores only the key's SHA-256: it verifies a proof but cannot make one.
[[nodiscard]] Key stored_key(const Key& key) noexcept;

/// key XOR HMAC-SHA256(stored_key(key), "oeme-login" | nonce | session | last_seen, LE).
[[nodiscard]] Key login_proof(const Key& key,
                              const Challenge& challenge,
                              std::uint32_t session,
                              std::uint64_t last_seen) noexcept;

/// Unmasks the key from the proof; its SHA-256 must equal `stored` (constant-time compare).
[[nodiscard]] bool login_proven(const Key& stored,
                                const Challenge& challenge,
                                std::uint32_t session,
                                std::uint64_t last_seen,
                                const Key& proof) noexcept;

struct Logout {
    static constexpr Type kType = Type::LOGOUT;
};

struct Resend {
    static constexpr Type kType = Type::RESEND;
    std::uint64_t from = 0;
};

/// `NewOrder::post_only` bits 1-4: reduce-only, day, trailing, mark trigger.
inline constexpr std::uint8_t kNewOrderInstructionsMax = 31;

struct NewOrder {
    static constexpr Type kType = Type::NEW_ORDER;
    std::uint64_t client_seq = 0;
    std::int64_t cl_ord_id = 0;
    std::int32_t symbol = 0;
    std::uint8_t side = 0;
    std::uint8_t type = 0;
    std::uint8_t post_only = 0; ///< bit 0 post-only; bits 1-4 the order's flags
    std::uint8_t stp = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t reserve_price = 0;
    std::int64_t display_size = 0;
    std::int64_t stop_price = 0;
    std::int64_t expire_time = 0;
};

struct Cancel {
    static constexpr Type kType = Type::CANCEL;
    std::uint64_t client_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
};

struct Move {
    static constexpr Type kType = Type::MOVE;
    std::uint64_t client_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
    std::int64_t price = 0;
};

struct Reduce {
    static constexpr Type kType = Type::REDUCE;
    std::uint64_t client_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
    std::int64_t size = 0;
};

struct Replace {
    static constexpr Type kType = Type::REPLACE;
    std::uint64_t client_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t symbol = 0;
    std::uint8_t side = 0;
    std::array<std::uint8_t, 3> reserved{};
    std::int64_t price = 0;
    std::int64_t size_change = 0;
    std::int64_t reserve_price = 0;
};

struct Increase {
    static constexpr Type kType = Type::INCREASE;
    std::uint64_t client_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t symbol = 0;
    std::uint8_t side = 0;
    std::array<std::uint8_t, 3> reserved{};
    std::int64_t size = 0;
    std::int64_t reserve_price = 0;
};

struct CancelAll {
    static constexpr Type kType = Type::CANCEL_ALL;
    std::uint64_t client_seq = 0;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
};
inline constexpr std::int32_t kEverySymbol = -1;

/// Answered in the session's stream, consistent as of the request reaching the core.
struct StateRequest {
    static constexpr Type kType = Type::STATE_REQUEST;
    std::uint32_t request = 0;
    std::int32_t symbol = kEverySymbol;
};

/// Resent from the replicated history: the client drops duplicates by order, trade, shard_seq.
struct HistoryRequest {
    static constexpr Type kType = Type::HISTORY_REQUEST;
    std::uint32_t request = 0;
    std::uint32_t reserved = 0;
    std::int64_t since = 0; ///< ns since the Unix epoch
};

/// LOGIN_ACCEPTED flag: messages after `last_seen` are gone or were an earlier start's.
inline constexpr std::uint32_t kLoginGap = 1;

struct LoginAccepted {
    static constexpr Type kType = Type::LOGIN_ACCEPTED;
    std::uint64_t epoch = 0;
    std::uint32_t session = 0;
    /// Bits 0-15 flags (`kLoginGap`); bits 16-31 the capabilities granted (`granted`).
    std::uint32_t flags = 0;
    std::uint64_t next_out_seq = 0;
    std::uint64_t replay_from = 0; ///< `next_out_seq` when nothing is resent
};

[[nodiscard]] constexpr std::uint16_t granted(const LoginAccepted& accepted) noexcept {
    return static_cast<std::uint16_t>(accepted.flags >> kCapabilitiesShift);
}

struct LoginRejected {
    static constexpr Type kType = Type::LOGIN_REJECTED;
    std::int32_t result = 0;
    std::uint16_t newest = 0;
    std::uint16_t oldest = 0;
};

struct LoggedOut {
    static constexpr Type kType = Type::LOGGED_OUT;
    std::uint64_t out_seq = 0;
};

/// `time`: the gateway's journaled stamp, so a standby reproduces it; `account`: for drop copies.
struct Ack {
    static constexpr Type kType = Type::ACK;
    std::uint64_t out_seq = 0;
    std::uint64_t client_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t result = 0;
    std::int8_t shard = -1;
    std::array<std::uint8_t, 3> reserved{};
    std::int64_t shard_seq = 0;
    std::int64_t time = 0; ///< nanoseconds since the epoch; the gateway's own for its refusals
    std::int64_t account = 0;
};

inline constexpr std::uint8_t kTaker = 0;
inline constexpr std::uint8_t kMaker = 1;

/// FILL flag: `fee` is set; never for futures, whose fee the gateway cannot know.
inline constexpr std::uint8_t kFeeKnown = 1;

struct Fill {
    static constexpr Type kType = Type::FILL;
    std::uint64_t out_seq = 0;
    std::int64_t order_id = 0;
    std::int64_t trade_id = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int32_t symbol = 0;
    std::uint8_t side = 0;
    std::uint8_t role = 0;
    std::uint8_t done = 0;
    std::uint8_t flags = 0;
    std::int64_t counter_order_id = 0;
    std::int8_t shard = -1;
    std::array<std::uint8_t, 3> reserved{};
    std::int32_t fee_currency = 0;
    std::int64_t shard_seq = 0;
    std::int64_t time = 0;
    std::int64_t account = 0;
    std::int64_t fee = 0; ///< negative: a rebate
};

enum class Why : std::uint8_t {
    CANCELLED = 0,
    NOT_PUT_IN = 1,
    SELF_TRADE = 2,
    MASS_CANCEL = 3,
    EXPIRED = 4,
};

struct OrderDone {
    static constexpr Type kType = Type::ORDER_DONE;
    std::uint64_t out_seq = 0;
    std::int64_t order_id = 0;
    std::int64_t size = 0;
    std::int32_t symbol = 0;
    std::uint8_t side = 0;
    Why why = Why::CANCELLED;
    std::uint8_t done = 0;
    std::uint8_t reason = 0; ///< the core's RejectReason, for NOT_PUT_IN
    std::int8_t shard = -1;
    std::array<std::uint8_t, 7> reserved{};
    std::int64_t shard_seq = 0;
    std::int64_t time = 0;
    std::int64_t account = 0;
};

struct Triggered {
    static constexpr Type kType = Type::TRIGGERED;
    std::uint64_t out_seq = 0;
    std::int64_t order_id = 0;
    std::int32_t symbol = 0;
    std::uint8_t side = 0;
    std::array<std::uint8_t, 3> reserved{};
    std::int8_t shard = -1;
    std::array<std::uint8_t, 7> reserved2{};
    std::int64_t shard_seq = 0;
    std::int64_t time = 0;
    std::int64_t account = 0;
};

struct OrderStatus {
    static constexpr Type kType = Type::ORDER_STATUS;
    std::uint64_t out_seq = 0;
    std::uint32_t request = 0;
    std::int32_t symbol = 0;
    std::int64_t order_id = 0;
    std::int64_t price = 0;
    std::int64_t size = 0; ///< the order's whole size
    std::int64_t filled = 0;
    std::int64_t reserve_price = 0;
    std::int64_t time = 0; ///< when it was placed
    std::uint8_t side = 0;
    std::uint8_t post_only = 0; ///< as NewOrder's: bit 0 post-only, bits 1-2 its resting flags
    std::array<std::uint8_t, 6> reserved{};
};

/// Net of open orders' holds.
struct Balance {
    static constexpr Type kType = Type::BALANCE;
    std::uint64_t out_seq = 0;
    std::uint32_t request = 0;
    std::int32_t currency = 0;
    std::int64_t amount = 0;
};

/// `volume` positive long, negative short.
struct Position {
    static constexpr Type kType = Type::POSITION;
    std::uint64_t out_seq = 0;
    std::uint32_t request = 0;
    std::int32_t symbol = 0;
    std::int64_t volume = 0;
    std::int64_t open_price_sum = 0;
    std::int64_t profit = 0;
    std::int64_t pending_buy = 0;
    std::int64_t pending_sell = 0;
};

enum class FundsKind : std::uint8_t {
    DEPOSIT = 0, ///< an operator's adjustment; `amount` negative takes money off
    WITHDRAWAL_HELD = 1,
    WITHDRAWAL_SETTLED = 2,
    WITHDRAWAL_CANCELLED = 3,
};

struct FundsMovement {
    static constexpr Type kType = Type::FUNDS_MOVEMENT;
    std::uint64_t out_seq = 0;
    std::uint32_t reserved = 0;
    std::int32_t currency = 0;
    std::int64_t transaction = 0; ///< the deposit's transaction number or the withdrawal's id
    std::int64_t amount = 0;
    std::int64_t balance = 0; ///< after it, net of order holds
    std::int64_t held = 0; ///< withdrawal holds after it
    FundsKind kind = FundsKind::DEPOSIT;
    std::array<std::uint8_t, 7> reserved2{};
    std::int64_t time = 0;
    std::int64_t account = 0;
};

struct Withdrawal {
    static constexpr Type kType = Type::WITHDRAWAL;
    std::uint64_t out_seq = 0;
    std::uint32_t request = 0;
    std::int32_t currency = 0;
    std::int64_t id = 0;
    std::int64_t amount = 0;
};

inline constexpr std::uint8_t kStateAnswer = 1;
inline constexpr std::uint8_t kHistoryAnswer = 2;

struct RequestDone {
    static constexpr Type kType = Type::REQUEST_DONE;
    std::uint64_t out_seq = 0;
    std::uint32_t request = 0;
    std::int32_t result = 0;
    std::uint32_t count = 0; ///< the messages before it that answer the request
    std::uint8_t kind = 0;
    std::uint8_t found = 0; ///< a state: the core knows the account
    std::uint8_t status = 0; ///< a state: the account's UserStatus
    std::uint8_t reserved = 0;
    /// A state: when the request was taken. A history: the newest `time` it sent, or 0.
    std::int64_t time = 0;
};

static_assert(sizeof(Heartbeat) == 8);
static_assert(sizeof(Login) == 48);
static_assert(sizeof(Challenge) == 32);
static_assert(sizeof(Resend) == 8);
static_assert(sizeof(NewOrder) == 72);
static_assert(sizeof(Cancel) == 24);
static_assert(sizeof(Move) == 32);
static_assert(sizeof(Reduce) == 32);
static_assert(sizeof(Replace) == 48);
static_assert(sizeof(Increase) == 40);
static_assert(sizeof(CancelAll) == 16);
static_assert(sizeof(StateRequest) == 8);
static_assert(sizeof(HistoryRequest) == 16);
static_assert(sizeof(LoginAccepted) == 32);
static_assert(sizeof(LoginRejected) == 8);
static_assert(sizeof(LoggedOut) == 8);
static_assert(sizeof(Ack) == 56);
static_assert(sizeof(Fill) == 96);
static_assert(sizeof(OrderDone) == 64);
static_assert(sizeof(Triggered) == 56);
static_assert(sizeof(OrderStatus) == 72);
static_assert(sizeof(Balance) == 24);
static_assert(sizeof(Position) == 56);
static_assert(sizeof(RequestDone) == 32);
static_assert(sizeof(FundsMovement) == 72);
static_assert(sizeof(Withdrawal) == 32);

inline constexpr std::size_t kMaxOrderEntryFrame = kFrameLength<Fill>;
static_assert(kFrameLength<OrderStatus> <= kMaxOrderEntryFrame);

enum class GatewayResult : std::int32_t {
    MALFORMED = -7001,
    NOT_LOGGED_IN = -7002,
    LOGIN_REFUSED = -7003,
    SESSION_BUSY = -7004,
    VERSION = -7005,
    THROTTLED = -7006,
    SEQUENCE = -7007,
    FIELD = -7008,
    NOT_SERVING = -7009,
    BUSY = -7010, ///< a request of the session's is still being answered
    NOT_PERMITTED = -7011,
    OVERLOADED = -7012,
    /// Still queued in the gateway when a cancel-on-disconnect session dropped.
    DISCONNECTED = -7013,
};

[[nodiscard]] std::string_view result_name(std::int32_t code) noexcept;

} // namespace oeme::wire
