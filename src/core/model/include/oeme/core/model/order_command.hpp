// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/matcher_event.hpp"

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace oeme::core {

class L2MarketData;

/// Binary frames: payload words in `order_id`, `price`, `reserve_bid_price`, `size`, `uid`;
/// last-frame flag in `symbol`. Risk and matching read only the first cache line.
struct OrderCommand {
    std::int64_t price = 0; ///< limit price, or budget, or signed amount
    std::int64_t size = 0; ///< lots, or depth, or payload word
    std::int64_t reserve_bid_price = 0;
    std::int64_t order_id = 0;
    std::int64_t uid = 0;
    std::int64_t timestamp = 0; ///< supplied; the core never reads a clock

    std::int32_t symbol = 0;

    /// Only shard 0 writes it for global commands.
    CommandResultCode result_code = CommandResultCode::NEW;

    EventRef matcher_event = kNoEvent;

    OrderCommandType command = OrderCommandType::NOP;

    /// For CANCEL, MOVE and REDUCE matching writes the order's side back.
    OrderAction action = OrderAction::ASK;

    OrderType order_type = OrderType::GTC;

    bool post_only = false;

    std::int64_t events_group = 0;

    /// Non-owning: the slot's `l2_buffer` in the ring, the book's buffer elsewhere.
    L2MarketData* market_data = nullptr;

    /// Never cleared: later stages read it after matching moves on.
    L2MarketData* l2_buffer = nullptr;

    std::int64_t display_size = 0;
    std::int64_t stop_price = 0;
    std::int64_t expire_time = 0; ///< book time; 0 for none

    std::int32_t user_cookie = 0;
    std::int32_t service_flags = 0; ///< bit 0: an L2 refresh was requested

    SelfTradePrevention stp = SelfTradePrevention::VENUE;

    // Output: the one matching shard the command went to and its gapless 48-bit number there;
    // -1 and 0 for a command every shard or no shard takes.
    std::int8_t matching_shard = -1;
    std::uint16_t shard_sequence_high = 0;
    std::uint32_t shard_sequence_low = 0;

    [[nodiscard]] constexpr std::int64_t shard_sequence() const noexcept {
        return static_cast<std::int64_t>((std::uint64_t{shard_sequence_high} << 32)
                                         | shard_sequence_low);
    }
    constexpr void set_shard_sequence(std::int64_t value) noexcept {
        shard_sequence_high = static_cast<std::uint16_t>(static_cast<std::uint64_t>(value) >> 32);
        shard_sequence_low = static_cast<std::uint32_t>(value);
    }

    // 0 is never a duplicate; at or below the session's highest applied, not executed again.
    std::int64_t client_seq = 0;
    std::int32_t session_id = 0;

    std::uint8_t order_flags = 0;

    [[nodiscard]] constexpr bool is_mutating() const noexcept {
        return oeme::core::is_mutating(command);
    }

    constexpr void clear_carried_references() noexcept {
        matcher_event = kNoEvent;
        market_data = nullptr;
    }
};

// Several shards write these through `std::atomic_ref`, which needs natural alignment.
static_assert(offsetof(OrderCommand, matcher_event) % alignof(EventRef) == 0);
static_assert(offsetof(OrderCommand, result_code) % alignof(CommandResultCode) == 0);

static_assert(offsetof(OrderCommand, order_type) < 64);
static_assert(offsetof(OrderCommand, events_group) >= 64);
static_assert(sizeof(OrderCommand) == 144);
static_assert(alignof(OrderCommand) == 8);
static_assert(std::is_trivially_copyable_v<OrderCommand>);
static_assert(std::is_standard_layout_v<OrderCommand>);

/// For a command every shard answers: a failure wins, a success never overwrites one.
void cas_result(OrderCommand& cmd,
                bool ok,
                CommandResultCode success,
                CommandResultCode failure) noexcept;

} // namespace oeme::core
