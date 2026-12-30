// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/matcher_event.hpp"
#include "oeme/core/model/order_command.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>

namespace oeme::core {

class L2MarketData;

/// `OrderCommand`'s second line, kept in an array beside the ring's slots.
struct CommandExtras {
    // Written at a group's first command only; readers follow `kGroupStarts` in sequence order.
    std::int64_t events_group = 0;
    L2MarketData* market_data = nullptr;
    L2MarketData* l2_buffer = nullptr;
    std::int64_t display_size = 0;
    std::int64_t stop_price = 0;
    std::int64_t expire_time = 0;
    std::int32_t user_cookie = 0;
    bool post_only = false;
    std::uint8_t order_flags = 0;
    std::int64_t client_seq = 0;
    std::int32_t session_id = 0;
    bool duplicate = false;
};

/// The first cache line of `OrderCommand` plus flags.
struct alignas(64) CoreCommand {
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t reserve_bid_price = 0;
    std::int64_t order_id = 0;
    std::int64_t uid = 0;
    std::int64_t timestamp = 0;
    std::int32_t symbol = 0;
    CommandResultCode result_code = CommandResultCode::NEW;
    EventRef matcher_event = kNoEvent;
    OrderCommandType command = OrderCommandType::NOP;
    OrderAction action = OrderAction::ASK;
    OrderType order_type = OrderType::GTC;

    // Relaxed atomics: a matching shard raises `kHasMarketData` while the journal reads the group
    // and L2 bits. Ordering comes from the stages' sequences.
    std::uint8_t flags = 0;

    [[nodiscard]] std::uint8_t flags_now() const noexcept {
        return __atomic_load_n(&flags, __ATOMIC_RELAXED);
    }
    void set_flags(std::uint8_t value) noexcept {
        __atomic_store_n(&flags, value, __ATOMIC_RELAXED);
    }

    static constexpr std::uint8_t kGroupStarts = 1;
    static constexpr std::uint8_t kL2Requested = 2;
    static constexpr std::uint8_t kHasMarketData = 4;
    static constexpr std::uint8_t kHasOrderExtras = 8;
    static constexpr std::uint8_t kHasCookie = 16; ///< also a session or client number
    static constexpr unsigned kStpShift = 5;
    static constexpr std::uint8_t kStpBits = 0xE0;

    /// An unknown code is kept as 7, which R1 refuses.
    [[nodiscard]] static constexpr std::uint8_t stp_flags(SelfTradePrevention stp) noexcept {
        const auto code = static_cast<std::uint8_t>(to_code(stp));
        const auto last = static_cast<std::uint8_t>(to_code(SelfTradePrevention::CANCEL_BOTH));
        return static_cast<std::uint8_t>((code <= last ? code : 7U) << kStpShift);
    }

    [[nodiscard]] constexpr bool is_mutating() const noexcept {
        return oeme::core::is_mutating(command);
    }

    [[nodiscard]] bool group_starts() const noexcept { return (flags_now() & kGroupStarts) != 0; }
    [[nodiscard]] std::int32_t service_flags() const noexcept {
        return (flags_now() & kL2Requested) != 0 ? 1 : 0;
    }

    [[nodiscard]] std::int64_t display_size() const noexcept {
        return (flags_now() & kHasOrderExtras) != 0 ? extras().display_size : 0;
    }
    [[nodiscard]] std::int64_t stop_price() const noexcept {
        return (flags_now() & kHasOrderExtras) != 0 ? extras().stop_price : 0;
    }
    [[nodiscard]] std::int64_t expire_time() const noexcept {
        return (flags_now() & kHasOrderExtras) != 0 ? extras().expire_time : 0;
    }
    [[nodiscard]] bool post_only() const noexcept {
        return (flags_now() & kHasOrderExtras) != 0 && extras().post_only;
    }
    [[nodiscard]] std::uint8_t order_flags() const noexcept {
        return (flags_now() & kHasOrderExtras) != 0 ? extras().order_flags : 0;
    }
    [[nodiscard]] SelfTradePrevention stp() const noexcept {
        return static_cast<SelfTradePrevention>(flags_now() >> kStpShift);
    }
    [[nodiscard]] std::int32_t user_cookie() const noexcept;
    [[nodiscard]] std::int32_t session_id() const noexcept;
    [[nodiscard]] std::int64_t client_seq() const noexcept;
    [[nodiscard]] L2MarketData* market_data() const noexcept;
    [[nodiscard]] L2MarketData* l2_buffer() const noexcept;

    void set_market_data(L2MarketData* data) noexcept;
    void set_user_cookie(std::int32_t cookie) noexcept;
    void set_client_identity(std::int32_t session, std::int64_t seq) noexcept;
    [[nodiscard]] bool is_duplicate() const noexcept;
    void mark_duplicate() noexcept;

    [[nodiscard]] std::int64_t events_group() const noexcept;
    void start_group(std::int64_t group) noexcept;

    void clear_carried_references() noexcept {
        matcher_event = kNoEvent;
        set_flags(static_cast<std::uint8_t>(flags_now() & ~kHasMarketData));
    }

    /// Valid only for a command in a `CommandArena`.
    [[nodiscard]] CommandExtras& extras() const noexcept;
};

static_assert(sizeof(CoreCommand) == 64);
static_assert(alignof(CoreCommand) == 64);
static_assert(std::is_trivially_copyable_v<CoreCommand>);
static_assert(std::is_standard_layout_v<CoreCommand>);
static_assert(offsetof(CoreCommand, symbol) == offsetof(OrderCommand, symbol));
static_assert(offsetof(CoreCommand, result_code) == offsetof(OrderCommand, result_code));
static_assert(offsetof(CoreCommand, matcher_event) == offsetof(OrderCommand, matcher_event));
static_assert(offsetof(CoreCommand, order_type) == offsetof(OrderCommand, order_type));

/// Registered by address, so a command's extras are found from the command.
class CommandArena {
public:
    CommandArena(CoreCommand* slots, std::size_t count);
    explicit CommandArena(std::size_t count);
    ~CommandArena();

    CommandArena(const CommandArena&) = delete;
    CommandArena& operator=(const CommandArena&) = delete;

    [[nodiscard]] CoreCommand& operator[](std::size_t index) noexcept { return slots_[index]; }
    [[nodiscard]] CommandExtras& extras(std::size_t index) noexcept { return extras_[index]; }
    [[nodiscard]] std::size_t size() const noexcept { return count_; }

    [[nodiscard]] bool holds(const CoreCommand& cmd) const noexcept {
        const auto at = reinterpret_cast<std::uintptr_t>(&cmd);
        const auto base = reinterpret_cast<std::uintptr_t>(slots_);
        return at >= base && at < base + count_ * sizeof(CoreCommand);
    }
    [[nodiscard]] CommandExtras& extras_of(const CoreCommand& cmd) noexcept {
        const auto at = reinterpret_cast<std::uintptr_t>(&cmd);
        const auto base = reinterpret_cast<std::uintptr_t>(slots_);
        return extras_[(at - base) / sizeof(CoreCommand)];
    }

    [[nodiscard]] static CommandArena* find(const CoreCommand& cmd) noexcept;

private:
    std::unique_ptr<CoreCommand[]> owned_;
    CoreCommand* slots_;
    std::size_t count_;
    std::unique_ptr<CommandExtras[]> extras_;
};

void load_command(CoreCommand& core, const OrderCommand& cmd) noexcept;

void store_command(const CoreCommand& core, OrderCommand& cmd, std::int64_t group) noexcept;

template <typename Fn>
decltype(auto) with_core_command(OrderCommand& cmd, Fn&& fn);

namespace detail {
CoreCommand& scratch_acquire();
void scratch_release() noexcept;
} // namespace detail

template <typename Fn>
decltype(auto) with_core_command(OrderCommand& cmd, Fn&& fn) {
    CoreCommand& core = detail::scratch_acquire();
    struct Release {
        ~Release() { detail::scratch_release(); }
    } release;
    load_command(core, cmd);
    struct Store {
        const CoreCommand& core;
        OrderCommand& cmd;
        ~Store() { store_command(core, cmd, cmd.events_group); }
    } store{core, cmd};
    return std::forward<Fn>(fn)(core);
}

template <typename Fn>
decltype(auto) with_core_command(const OrderCommand& cmd, Fn&& fn) {
    CoreCommand& core = detail::scratch_acquire();
    struct Release {
        ~Release() { detail::scratch_release(); }
    } release;
    load_command(core, cmd);
    return std::forward<Fn>(fn)(static_cast<const CoreCommand&>(core));
}

void cas_result(CoreCommand& cmd,
                bool ok,
                CommandResultCode success,
                CommandResultCode failure) noexcept;

/// R1's hint that the user has nothing open in the symbol; any other code makes the book look.
inline constexpr CommandResultCode kNothingOpen = CommandResultCode::ACCEPTED;

/// The same for a whole account, in `size` (replay rewrites it): every matching shard reads it,
/// and the leading shard's answer in the code may race the others' reads.
inline constexpr std::int64_t kNothingOpenSize = 1;

} // namespace oeme::core
