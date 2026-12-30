// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/journal.hpp"

#include "oeme/core/model/core_command.hpp"

namespace oeme::core {
namespace {

// A placement's packed byte: bit 0 side, bits 1-4 order type; bit 5: display size and stop price
// follow; bit 6: an expiry time follows them; bit 7: an instructions byte comes last.
constexpr std::int8_t kPlacementExtension = 0x20;
constexpr std::int8_t kPlacementExpiry = 0x40;
constexpr std::uint8_t kPlacementInstructions = 0x80;

// Instructions byte: bit 0 post-only, bits 1-3 self-trade prevention, bits 4-7 order flags.
constexpr std::uint8_t kInstructionPostOnly = 0x01;

[[nodiscard]] std::uint8_t pack_instructions(bool post_only,
                                             SelfTradePrevention stp,
                                             std::uint8_t flags) noexcept {
    return static_cast<std::uint8_t>((static_cast<unsigned>(to_code(stp)) << 1U)
                                     | (post_only ? kInstructionPostOnly : 0U)
                                     | (static_cast<unsigned>(flags & order_flags::kKnown) << 4U));
}

// A zero byte is refused: the writer would not have set the flag for it.
[[nodiscard]] bool unpack_instructions(std::int8_t byte,
                                       bool& post_only,
                                       SelfTradePrevention& stp,
                                       std::uint8_t& flags) noexcept {
    const auto bits = static_cast<std::uint8_t>(byte);
    const std::optional<SelfTradePrevention> mode =
        from_code<SelfTradePrevention>(static_cast<std::int8_t>((bits >> 1U) & 7U));
    if (bits == 0 || !mode.has_value()) {
        return false;
    }
    post_only = (bits & kInstructionPostOnly) != 0;
    stp = *mode;
    flags = static_cast<std::uint8_t>(bits >> 4U);
    return true;
}

[[nodiscard]] std::int8_t pack_action_and_type(OrderAction action, OrderType type) noexcept {
    return static_cast<std::int8_t>((to_code(type) << 1) | to_code(action));
}

[[nodiscard]] bool unpack_action_and_type(std::int8_t packed,
                                          OrderAction& action,
                                          OrderType& type) noexcept {
    const std::optional<OrderAction> decoded_action =
        from_code<OrderAction>(static_cast<std::int8_t>(packed & 0b1));
    const std::optional<OrderType> decoded_type =
        from_code<OrderType>(static_cast<std::int8_t>((packed >> 1) & 0b1111));
    if (!decoded_action.has_value() || !decoded_type.has_value()) {
        return false;
    }
    action = *decoded_action;
    type = *decoded_type;
    return true;
}

template <typename T>
bool take(std::optional<T> value, T& out) noexcept {
    if (!value.has_value()) {
        return false;
    }
    out = *value;
    return true;
}

} // namespace

bool is_journaled(OrderCommandType type) noexcept {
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
    case OrderCommandType::RESET:
    case OrderCommandType::PERSIST_STATE_RISK:
        return true;

    // PERSIST_STATE_MATCHING mutates but replaying it would write its snapshot a second time.
    case OrderCommandType::PERSIST_STATE_MATCHING:
    case OrderCommandType::ORDER_BOOK_REQUEST:
    case OrderCommandType::BINARY_DATA_QUERY:
    case OrderCommandType::GROUPING_CONTROL:
    case OrderCommandType::NOP:
    case OrderCommandType::SHUTDOWN_SIGNAL:
    // The compressed-block marker's code, not a command.
    case OrderCommandType::RESERVED_COMPRESSED:
        return false;
    }
    return false;
}

namespace {

// The journal stage runs beside the engines, so it reads only input fields, none they write.
std::int32_t service_flags_of(const OrderCommand& cmd) noexcept {
    return cmd.service_flags;
}
std::int32_t service_flags_of(const CoreCommand& cmd) noexcept {
    return cmd.service_flags();
}
std::int32_t user_cookie_of(const OrderCommand& cmd) noexcept {
    return cmd.user_cookie;
}
std::int32_t user_cookie_of(const CoreCommand& cmd) noexcept {
    return cmd.user_cookie();
}
std::int64_t display_size_of(const OrderCommand& cmd) noexcept {
    return cmd.display_size;
}
std::int64_t display_size_of(const CoreCommand& cmd) noexcept {
    return cmd.display_size();
}
std::int64_t stop_price_of(const OrderCommand& cmd) noexcept {
    return cmd.stop_price;
}
std::int64_t stop_price_of(const CoreCommand& cmd) noexcept {
    return cmd.stop_price();
}
std::int64_t expire_time_of(const OrderCommand& cmd) noexcept {
    return cmd.expire_time;
}
std::int64_t expire_time_of(const CoreCommand& cmd) noexcept {
    return cmd.expire_time();
}
bool post_only_of(const OrderCommand& cmd) noexcept {
    return cmd.post_only;
}
bool post_only_of(const CoreCommand& cmd) noexcept {
    return cmd.post_only();
}
std::uint8_t order_flags_of(const OrderCommand& cmd) noexcept {
    return cmd.order_flags;
}
std::uint8_t order_flags_of(const CoreCommand& cmd) noexcept {
    return cmd.order_flags();
}
SelfTradePrevention stp_of(const OrderCommand& cmd) noexcept {
    return cmd.stp;
}
SelfTradePrevention stp_of(const CoreCommand& cmd) noexcept {
    return cmd.stp();
}
std::int32_t session_id_of(const OrderCommand& cmd) noexcept {
    return cmd.session_id;
}
std::int32_t session_id_of(const CoreCommand& cmd) noexcept {
    return cmd.session_id();
}
std::int64_t client_seq_of(const OrderCommand& cmd) noexcept {
    return cmd.client_seq;
}
std::int64_t client_seq_of(const CoreCommand& cmd) noexcept {
    return cmd.client_seq();
}
std::uint32_t operator_of(const OrderCommand& cmd) noexcept {
    return command_operator(cmd);
}
std::uint32_t operator_of(const CoreCommand& cmd) noexcept {
    // Tested on the command alone, so hot-path placements read no further field.
    if (cmd.command == OrderCommandType::PLACE_ORDER) {
        return 0;
    }
    const std::int64_t id = cmd.stop_price();
    return id > 0 && id <= std::int64_t{0xFFFF'FFFF} ? static_cast<std::uint32_t>(id) : 0;
}

// Service flag bit 1: a client identity follows the payload (bit 0 is the L2 request).
constexpr std::int32_t kRecordHasIdentity = 2;
// Bit 2: the operator follows the payload and any identity.
constexpr std::int32_t kRecordHasOperator = 4;

template <typename Out, typename Command>
void write_payload(Out& out, const Command& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        out.write_i64(cmd.reserve_bid_price);
        out.write_i64(cmd.size);
        out.write_i32(user_cookie_of(cmd));
        {
            const bool extended = display_size_of(cmd) != 0 || stop_price_of(cmd) != 0;
            const bool expires = expire_time_of(cmd) != 0;
            std::int8_t packed = pack_action_and_type(cmd.action, cmd.order_type);
            if (extended) {
                packed = static_cast<std::int8_t>(packed | kPlacementExtension);
            }
            if (expires) {
                packed = static_cast<std::int8_t>(packed | kPlacementExpiry);
            }
            const std::uint8_t instructions =
                pack_instructions(post_only_of(cmd), stp_of(cmd), order_flags_of(cmd));
            if (instructions != 0) {
                packed = static_cast<std::int8_t>(static_cast<std::uint8_t>(packed)
                                                  | kPlacementInstructions);
            }
            out.write_i8(packed);
            if (extended) {
                out.write_i64(display_size_of(cmd));
                out.write_i64(stop_price_of(cmd));
            }
            if (expires) {
                out.write_i64(expire_time_of(cmd));
            }
            if (instructions != 0) {
                out.write_i8(static_cast<std::int8_t>(instructions));
            }
        }
        return;

    case OrderCommandType::CANCEL_ORDER:
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        return;

    case OrderCommandType::MOVE_ORDER:
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        return;

    case OrderCommandType::CANCEL_ALL_ORDERS:
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        return;

    case OrderCommandType::SET_MARK_PRICE:
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.price);
        return;

    case OrderCommandType::MOVE_SYMBOL:
        // The symbol and the shard it goes to.
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.size);
        return;

    case OrderCommandType::TIME_TICK:
        // The time is the header's timestamp, which for this command is the input.
        out.write_i32(cmd.symbol);
        return;

    case OrderCommandType::SET_SYMBOL_STATUS:
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.size);
        return;

    case OrderCommandType::SET_ACCOUNT_CLASS:
        out.write_i64(cmd.uid);
        out.write_i64(cmd.size);
        return;

    case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
        // The class, its groups, limits and mode.
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.size);
        out.write_i64(cmd.price);
        out.write_i64(cmd.reserve_bid_price);
        return;

    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
        out.write_i64(cmd.uid);
        return;

    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
        out.write_i32(cmd.symbol);
        return;

    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
        // Side and reserve price too, since risk checks use them; an increase carries no price.
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        out.write_i64(cmd.size);
        out.write_i64(cmd.reserve_bid_price);
        out.write_i8(to_code(cmd.action));
        return;

    case OrderCommandType::LIQUIDATE:
        // Only the inputs: replay recomputes the closing order's side and size.
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        return;

    case OrderCommandType::DELEVERAGE:
        // The two accounts and the symbol: replay works out the sides, sizes and price again.
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        return;

    case OrderCommandType::FUNDING:
        // The rate and the funding number.
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.price);
        out.write_i64(cmd.order_id);
        return;

    case OrderCommandType::SETTLE_SYMBOL:
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.price);
        return;

    case OrderCommandType::END_OF_DAY:
        // The symbol, and 1 in `size` for every symbol.
    case OrderCommandType::UNCROSS:
        // The symbol and the status after the uncross.
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.size);
        return;

    case OrderCommandType::SET_VOLATILITY_HALT:
        // The band in bps, the auction's length and the reference's interval.
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.price);
        out.write_i64(cmd.size);
        out.write_i64(cmd.order_id);
        return;

    case OrderCommandType::REDUCE_ORDER:
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.size);
        return;

    case OrderCommandType::BALANCE_ADJUSTMENT:
        // `symbol` is the currency, `order_id` the transaction id, `order_type` the adjustment.
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        out.write_i8(to_code(cmd.order_type));
        return;

    case OrderCommandType::WITHDRAW_HOLD:
        // `symbol` is the currency, `order_id` the withdrawal id, `price` the amount.
        out.write_i64(cmd.uid);
        out.write_i32(cmd.symbol);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        return;

    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
        // R1 writes the hold's currency and amount into `symbol` and `price` while the journal
        // reads the slot, so neither is recorded.
        out.write_i64(cmd.uid);
        out.write_i64(cmd.order_id);
        return;

    case OrderCommandType::ADD_USER:
    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
        out.write_i64(cmd.uid);
        return;

    case OrderCommandType::BINARY_DATA_COMMAND:
        // A -1 `symbol` marks the last frame.
        out.write_i8(cmd.symbol == -1 ? 1 : 0);
        out.write_i64(cmd.order_id);
        out.write_i64(cmd.price);
        out.write_i64(cmd.reserve_bid_price);
        out.write_i64(cmd.size);
        out.write_i64(cmd.uid);
        out.write_i32(user_cookie_of(cmd));
        return;

    case OrderCommandType::RESET:
        return;

    case OrderCommandType::PERSIST_STATE_RISK:
        // The snapshot id: recovery follows it into the journal's next base.
        out.write_i64(cmd.order_id);
        return;

    default:
        return;
    }
}

template <typename Out, typename Command>
void write_record(Out& out, const Command& cmd, std::int64_t sequence, std::int64_t group) {
    const std::int64_t client_seq = client_seq_of(cmd);
    const std::int32_t session_id = session_id_of(cmd);
    const bool identified = client_seq != 0 || session_id != 0;
    const std::uint32_t operator_id = operator_of(cmd);
    out.write_i8(to_code(cmd.command));
    out.write_i64(sequence);
    out.write_i64(cmd.timestamp);
    out.write_i32((service_flags_of(cmd) & ~(kRecordHasIdentity | kRecordHasOperator))
                  | (identified ? kRecordHasIdentity : 0)
                  | (operator_id != 0 ? kRecordHasOperator : 0));
    out.write_i64(group);
    write_payload(out, cmd);
    if (identified) {
        out.write_i32(session_id);
        out.write_i64(client_seq);
    }
    if (operator_id != 0) {
        out.write_i32(static_cast<std::int32_t>(operator_id));
    }
}

} // namespace

void write_journal_record(BytesWriter& out, const OrderCommand& cmd, std::int64_t sequence) {
    write_record(out, cmd, sequence, cmd.events_group);
}

void write_journal_record(BytesWriter& out,
                          const CoreCommand& cmd,
                          std::int64_t sequence,
                          std::int64_t group) {
    write_record(out, cmd, sequence, group);
}

namespace {

bool read_payload(BytesReader& in, OrderCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER: {
        std::int8_t packed = 0;
        std::int8_t instructions = 0;
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id) && take(in.read_i64(), cmd.price)
               && take(in.read_i64(), cmd.reserve_bid_price) && take(in.read_i64(), cmd.size)
               && take(in.read_i32(), cmd.user_cookie) && take(in.read_i8(), packed)
               && unpack_action_and_type(packed, cmd.action, cmd.order_type)
               && ((packed & kPlacementExtension) == 0
                   || (take(in.read_i64(), cmd.display_size) && take(in.read_i64(), cmd.stop_price)
                       && (cmd.display_size != 0 || cmd.stop_price != 0)))
               && ((packed & kPlacementExpiry) == 0
                   || (take(in.read_i64(), cmd.expire_time) && cmd.expire_time != 0))
               && ((static_cast<std::uint8_t>(packed) & kPlacementInstructions) == 0
                   || (take(in.read_i8(), instructions)
                       && unpack_instructions(instructions, cmd.post_only, cmd.stp,
                                              cmd.order_flags)));
    }

    case OrderCommandType::CANCEL_ORDER:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id);

    case OrderCommandType::MOVE_ORDER:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id) && take(in.read_i64(), cmd.price);

    case OrderCommandType::REDUCE_ORDER:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id) && take(in.read_i64(), cmd.size);

    case OrderCommandType::CANCEL_ALL_ORDERS:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol);

    case OrderCommandType::SET_MARK_PRICE:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.price);

    case OrderCommandType::MOVE_SYMBOL:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.size);

    case OrderCommandType::TIME_TICK:
        return take(in.read_i32(), cmd.symbol);

    case OrderCommandType::SET_SYMBOL_STATUS:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.size);

    case OrderCommandType::SET_ACCOUNT_CLASS:
        return take(in.read_i64(), cmd.uid) && take(in.read_i64(), cmd.size);

    case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.order_id)
               && take(in.read_i64(), cmd.size) && take(in.read_i64(), cmd.price)
               && take(in.read_i64(), cmd.reserve_bid_price);

    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
        return take(in.read_i64(), cmd.uid);

    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
        return take(in.read_i32(), cmd.symbol);

    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER: {
        std::int8_t action = 0;
        if (!take(in.read_i64(), cmd.uid) || !take(in.read_i32(), cmd.symbol)
            || !take(in.read_i64(), cmd.order_id) || !take(in.read_i64(), cmd.price)
            || !take(in.read_i64(), cmd.size) || !take(in.read_i64(), cmd.reserve_bid_price)
            || !take(in.read_i8(), action)) {
            return false;
        }
        const std::optional<OrderAction> side = from_code<OrderAction>(action);
        if (!side.has_value()) {
            return false;
        }
        cmd.action = *side;
        return true;
    }

    case OrderCommandType::LIQUIDATE:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id) && take(in.read_i64(), cmd.price);

    case OrderCommandType::DELEVERAGE:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id);

    case OrderCommandType::FUNDING:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.price)
               && take(in.read_i64(), cmd.order_id);

    case OrderCommandType::SETTLE_SYMBOL:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.price);

    case OrderCommandType::END_OF_DAY:
    case OrderCommandType::UNCROSS:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.size);

    case OrderCommandType::SET_VOLATILITY_HALT:
        return take(in.read_i32(), cmd.symbol) && take(in.read_i64(), cmd.price)
               && take(in.read_i64(), cmd.size) && take(in.read_i64(), cmd.order_id);

    case OrderCommandType::BALANCE_ADJUSTMENT: {
        std::int8_t adjustment = 0;
        if (!take(in.read_i64(), cmd.uid) || !take(in.read_i32(), cmd.symbol)
            || !take(in.read_i64(), cmd.order_id) || !take(in.read_i64(), cmd.price)
            || !take(in.read_i8(), adjustment)) {
            return false;
        }
        if (!from_code<BalanceAdjustmentType>(adjustment).has_value()) {
            return false;
        }
        cmd.order_type = static_cast<OrderType>(adjustment);
        return true;
    }

    case OrderCommandType::WITHDRAW_HOLD:
        return take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.symbol)
               && take(in.read_i64(), cmd.order_id) && take(in.read_i64(), cmd.price);

    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
        return take(in.read_i64(), cmd.uid) && take(in.read_i64(), cmd.order_id);

    case OrderCommandType::ADD_USER:
    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
        return take(in.read_i64(), cmd.uid);

    case OrderCommandType::BINARY_DATA_COMMAND: {
        std::int8_t last = 0;
        if (!take(in.read_i8(), last) || (last != 0 && last != 1)) {
            return false;
        }
        cmd.symbol = last == 1 ? -1 : 0;
        return take(in.read_i64(), cmd.order_id) && take(in.read_i64(), cmd.price)
               && take(in.read_i64(), cmd.reserve_bid_price) && take(in.read_i64(), cmd.size)
               && take(in.read_i64(), cmd.uid) && take(in.read_i32(), cmd.user_cookie);
    }

    case OrderCommandType::RESET:
        return true;

    case OrderCommandType::PERSIST_STATE_RISK:
        return take(in.read_i64(), cmd.order_id);

    default:
        return false;
    }
}

} // namespace

bool read_journal_record(BytesReader& in,
                         OrderCommand& cmd,
                         std::int64_t& sequence,
                         [[maybe_unused]] std::uint32_t version) {
    std::int8_t code = 0;
    if (!take(in.read_i8(), code)) {
        return false;
    }
    const std::optional<OrderCommandType> command = from_code<OrderCommandType>(code);
    if (!command.has_value() || !is_journaled(*command)) {
        return false;
    }

    cmd = OrderCommand{};
    cmd.command = *command;
    if (!take(in.read_i64(), sequence) || !take(in.read_i64(), cmd.timestamp)
        || !take(in.read_i32(), cmd.service_flags) || !take(in.read_i64(), cmd.events_group)) {
        return false;
    }

    const bool identified = (cmd.service_flags & kRecordHasIdentity) != 0;
    cmd.service_flags &= ~kRecordHasIdentity;
    const bool operated = (cmd.service_flags & kRecordHasOperator) != 0;
    cmd.service_flags &= ~kRecordHasOperator;
    if (!read_payload(in, cmd)) {
        return false;
    }
    // Refuse what the writer never produces: an identity of two zeros...
    if (identified
        && (!take(in.read_i32(), cmd.session_id) || !take(in.read_i64(), cmd.client_seq)
            || (cmd.session_id == 0 && cmd.client_seq == 0))) {
        return false;
    }
    if (!operated) {
        return true;
    }
    // ...or a zero operator, or an operator on a placement.
    std::int32_t operator_id = 0;
    if (!take(in.read_i32(), operator_id) || operator_id == 0
        || cmd.command == OrderCommandType::PLACE_ORDER) {
        return false;
    }
    set_command_operator(cmd, static_cast<std::uint32_t>(operator_id));
    return true;
}

void JournalWriter::append(const OrderCommand& cmd, std::int64_t sequence) {
    if (!is_journaled(cmd.command)) {
        return;
    }
    pending_.ensure(kMaxRecordBytes);
    write_record(pending_, cmd, sequence, cmd.events_group);
}

void JournalWriter::append(const CoreCommand& cmd, std::int64_t sequence, std::int64_t group) {
    if (!is_journaled(cmd.command)) {
        return;
    }
    pending_.ensure(kMaxRecordBytes);
    write_record(pending_, cmd, sequence, group);
}

bool JournalWriter::should_flush() const noexcept {
    return pending_.size() + kMaxRecordBytes >= config_.buffer_size;
}

std::size_t BlockSealer::frame_capacity(std::size_t records) noexcept {
    const std::size_t payload = std::max(records, compress_bound(records) + kBlockHeaderBytes);
    return kFrameHeaderBytes + payload;
}

std::size_t BlockSealer::seal(std::span<const std::byte> records,
                              std::byte* out,
                              std::size_t capacity) noexcept {
    std::byte* const payload = out + kFrameHeaderBytes;
    std::size_t frame_size = 0;

    const auto raw = [&] {
        std::memcpy(payload, records.data(), records.size());
        frame_size = kFrameHeaderBytes + records.size();
    };

    if (records.size() < threshold_) {
        raw();
    } else {
        const std::size_t written = compressor_.compress(
            records, std::span<std::byte>{payload + kBlockHeaderBytes,
                                          capacity - kFrameHeaderBytes - kBlockHeaderBytes});

        // Raw is always readable, so fall back to it whenever the reader would refuse the block.
        if (written == 0 || written > kMaxBlockBytes || records.size() > kMaxBlockBytes) {
            raw();
        } else {
            const auto put = [](std::byte* at, std::uint32_t value) {
                for (int i = 0; i < 4; ++i) {
                    at[i] = static_cast<std::byte>((value >> (24 - 8 * i)) & 0xFFU);
                }
            };
            payload[0] = static_cast<std::byte>(static_cast<std::uint8_t>(kCompressedBlockMarker));
            put(payload + 1, static_cast<std::uint32_t>(written));
            put(payload + 5, static_cast<std::uint32_t>(records.size()));
            frame_size = kFrameHeaderBytes + kBlockHeaderBytes + written;
        }
    }

    const std::span<std::byte> frame{out, frame_size};
    const std::span<const std::byte> body = frame.subspan(kFrameHeaderBytes);
    const auto put = [&frame](std::size_t at, std::uint32_t value) {
        for (int i = 0; i < 4; ++i) {
            frame[at + static_cast<std::size_t>(i)] =
                static_cast<std::byte>((value >> (24 - 8 * i)) & 0xFFU);
        }
    };
    put(0, kJournalMagic | kJournalVersion);
    put(4, static_cast<std::uint32_t>(body.size()));
    put(8, crc32(body));
    put(12, crc32(std::span<const std::byte>{frame}.first(kFrameHeaderBytes - 4)));
    return frame_size;
}

void JournalWriter::reserve_block(std::size_t records) {
    const std::size_t wanted = BlockSealer::frame_capacity(records);
    if (wanted > block_capacity_) {
        block_ = std::make_unique_for_overwrite<std::byte[]>(wanted);
        block_capacity_ = wanted;
    }
}

std::span<const std::byte> JournalWriter::take_block() {
    if (pending_.size() == 0) {
        return {};
    }
    const std::span<const std::byte> records = pending_.bytes();
    reserve_block(records.size());
    block_size_ = sealer_.seal(records, block_.get(), block_capacity_);
    pending_.clear();
    return std::span<const std::byte>{block_.get(), block_size_};
}

} // namespace oeme::core
