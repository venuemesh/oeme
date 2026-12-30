// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/core_command.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <mutex>
#include <stdexcept>
#include <vector>

namespace oeme::core {

namespace {

std::mutex g_mutex;
std::vector<CommandArena*> g_arenas;
// Bumped when an arena goes, so no thread trusts a cached range that was freed and reused.
std::atomic<std::uint64_t> g_epoch{1};

// Copied by value, never a pointer into an arena, which may be gone.
struct Cache {
    std::uintptr_t base = 0;
    std::uintptr_t end = 0;
    CommandExtras* extras = nullptr;
    std::uint64_t epoch = 0;
};
thread_local Cache t_cache;

// For a command in no arena: debug traps; release reads zeros, never a wild pointer.
thread_local CommandExtras t_nowhere;

CommandExtras* lookup(const CoreCommand& cmd) noexcept {
    const auto at = reinterpret_cast<std::uintptr_t>(&cmd);
    const std::uint64_t epoch = g_epoch.load(std::memory_order_acquire);
    if (t_cache.epoch == epoch && at >= t_cache.base && at < t_cache.end) {
        return t_cache.extras + (at - t_cache.base) / sizeof(CoreCommand);
    }
    const std::lock_guard lock{g_mutex};
    for (CommandArena* arena : g_arenas) {
        if (arena->holds(cmd)) {
            CommandExtras& first = arena->extras(0);
            const auto base = reinterpret_cast<std::uintptr_t>(&(*arena)[0]);
            t_cache = Cache{.base = base,
                            .end = base + arena->size() * sizeof(CoreCommand),
                            .extras = &first,
                            .epoch = g_epoch.load(std::memory_order_relaxed)};
            return &arena->extras_of(cmd);
        }
    }
    return nullptr;
}

CommandExtras& extras_or_nowhere(const CoreCommand& cmd) noexcept {
    if (CommandExtras* found = lookup(cmd)) {
        return *found;
    }
    assert(false && "a CoreCommand outside every arena has no extras");
    t_nowhere = CommandExtras{};
    return t_nowhere;
}

// Several slots, so nested `with_core_command` calls still find one free.
constexpr std::size_t kScratchSlots = 8;
thread_local std::unique_ptr<CommandArena> t_scratch;
thread_local std::size_t t_scratch_depth = 0;

} // namespace

CommandArena::CommandArena(CoreCommand* slots, std::size_t count)
    : slots_{slots}, count_{count}, extras_{std::make_unique<CommandExtras[]>(count)} {
    const std::lock_guard lock{g_mutex};
    g_arenas.push_back(this);
}

CommandArena::CommandArena(std::size_t count)
    : owned_{std::make_unique<CoreCommand[]>(count)},
      slots_{owned_.get()},
      count_{count},
      extras_{std::make_unique<CommandExtras[]>(count)} {
    const std::lock_guard lock{g_mutex};
    g_arenas.push_back(this);
}

CommandArena::~CommandArena() {
    const std::lock_guard lock{g_mutex};
    g_epoch.fetch_add(1, std::memory_order_acq_rel);
    std::erase(g_arenas, this);
}

CommandArena* CommandArena::find(const CoreCommand& cmd) noexcept {
    const std::lock_guard lock{g_mutex};
    for (CommandArena* arena : g_arenas) {
        if (arena->holds(cmd)) {
            return arena;
        }
    }
    return nullptr;
}

CommandExtras& CoreCommand::extras() const noexcept {
    return extras_or_nowhere(*this);
}

std::int32_t CoreCommand::user_cookie() const noexcept {
    return (flags_now() & kHasCookie) != 0 ? extras().user_cookie : 0;
}

std::int32_t CoreCommand::session_id() const noexcept {
    return (flags_now() & kHasCookie) != 0 ? extras().session_id : 0;
}

std::int64_t CoreCommand::client_seq() const noexcept {
    return (flags_now() & kHasCookie) != 0 ? extras().client_seq : 0;
}

bool CoreCommand::is_duplicate() const noexcept {
    return (flags_now() & kHasCookie) != 0 && extras().duplicate;
}

void CoreCommand::mark_duplicate() noexcept {
    extras().duplicate = true;
    command = OrderCommandType::NOP;
}

L2MarketData* CoreCommand::market_data() const noexcept {
    return (flags_now() & kHasMarketData) != 0 ? extras().market_data : nullptr;
}

L2MarketData* CoreCommand::l2_buffer() const noexcept {
    const CommandExtras* found = lookup(*this);
    return found != nullptr ? found->l2_buffer : nullptr;
}

void CoreCommand::set_market_data(L2MarketData* data) noexcept {
    if (data == nullptr) {
        set_flags(static_cast<std::uint8_t>(flags_now() & ~kHasMarketData));
        return;
    }
    extras().market_data = data;
    set_flags(static_cast<std::uint8_t>(flags_now() | kHasMarketData));
}

void CoreCommand::set_user_cookie(std::int32_t cookie) noexcept {
    if (cookie == 0 && session_id() == 0 && client_seq() == 0) {
        set_flags(static_cast<std::uint8_t>(flags_now() & ~kHasCookie));
        return;
    }
    CommandExtras& e = extras();
    if ((flags_now() & kHasCookie) == 0) {
        e.session_id = 0; // the extras are the slot's from a lap ago
        e.client_seq = 0;
        e.duplicate = false;
    }
    e.user_cookie = cookie;
    set_flags(static_cast<std::uint8_t>(flags_now() | kHasCookie));
}

void CoreCommand::set_client_identity(std::int32_t session, std::int64_t seq) noexcept {
    if (session == 0 && seq == 0 && user_cookie() == 0) {
        set_flags(static_cast<std::uint8_t>(flags_now() & ~kHasCookie));
        return;
    }
    CommandExtras& e = extras();
    if ((flags_now() & kHasCookie) == 0) {
        e.user_cookie = 0;
    }
    e.session_id = session;
    e.client_seq = seq;
    e.duplicate = false;
    set_flags(static_cast<std::uint8_t>(flags_now() | kHasCookie));
}

std::int64_t CoreCommand::events_group() const noexcept {
    return extras().events_group;
}

void CoreCommand::start_group(std::int64_t group) noexcept {
    extras().events_group = group;
    set_flags(static_cast<std::uint8_t>(flags_now() | kGroupStarts));
}

void load_command(CoreCommand& core, const OrderCommand& cmd) noexcept {
    core.price = cmd.price;
    core.size = cmd.size;
    core.reserve_bid_price = cmd.reserve_bid_price;
    core.order_id = cmd.order_id;
    core.uid = cmd.uid;
    core.timestamp = cmd.timestamp;
    core.symbol = cmd.symbol;
    core.result_code = cmd.result_code;
    core.matcher_event = cmd.matcher_event;
    core.command = cmd.command;
    core.action = cmd.action;
    core.order_type = cmd.order_type;

    CommandExtras& extras = core.extras();
    extras.events_group = cmd.events_group;
    extras.market_data = cmd.market_data;
    extras.l2_buffer = cmd.l2_buffer;
    extras.display_size = cmd.display_size;
    extras.stop_price = cmd.stop_price;
    extras.expire_time = cmd.expire_time;
    extras.user_cookie = cmd.user_cookie;
    extras.post_only = cmd.post_only;
    extras.order_flags = cmd.order_flags;
    extras.client_seq = cmd.client_seq;
    extras.session_id = cmd.session_id;
    extras.duplicate = false;

    std::uint8_t flags = CoreCommand::stp_flags(cmd.stp);
    if (cmd.display_size != 0 || cmd.stop_price != 0 || cmd.expire_time != 0 || cmd.post_only
        || cmd.order_flags != 0) {
        flags |= CoreCommand::kHasOrderExtras;
    }
    if (cmd.user_cookie != 0 || cmd.client_seq != 0 || cmd.session_id != 0) {
        flags |= CoreCommand::kHasCookie;
    }
    if (cmd.market_data != nullptr) {
        flags |= CoreCommand::kHasMarketData;
    }
    if ((cmd.service_flags & 1) != 0) {
        flags |= CoreCommand::kL2Requested;
    }
    core.set_flags(flags);
}

void store_command(const CoreCommand& core, OrderCommand& cmd, std::int64_t group) noexcept {
    cmd.price = core.price;
    cmd.size = core.size;
    cmd.reserve_bid_price = core.reserve_bid_price;
    cmd.order_id = core.order_id;
    cmd.uid = core.uid;
    cmd.timestamp = core.timestamp;
    cmd.symbol = core.symbol;
    cmd.result_code = core.result_code;
    cmd.matcher_event = core.matcher_event;
    cmd.command = core.command;
    cmd.action = core.action;
    cmd.order_type = core.order_type;

    cmd.events_group = core.group_starts() ? core.events_group() : group;
    cmd.market_data = core.market_data();
    cmd.display_size = core.display_size();
    cmd.stop_price = core.stop_price();
    cmd.expire_time = core.expire_time();
    cmd.post_only = core.post_only();
    cmd.order_flags = core.order_flags();
    cmd.stp = core.stp();
    cmd.user_cookie = core.user_cookie();
    cmd.session_id = core.session_id();
    cmd.client_seq = core.client_seq();
    cmd.service_flags = core.service_flags();
}

namespace detail {

CoreCommand& scratch_acquire() {
    if (!t_scratch) {
        t_scratch = std::make_unique<CommandArena>(kScratchSlots);
    }
    if (t_scratch_depth == kScratchSlots) {
        throw std::logic_error{"with_core_command nested deeper than its scratch arena"};
    }
    return (*t_scratch)[t_scratch_depth++];
}

void scratch_release() noexcept {
    --t_scratch_depth;
}

} // namespace detail

} // namespace oeme::core
