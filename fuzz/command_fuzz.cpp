// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/money_check.hpp"
#include "oeme/core/engine/exchange_core.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <span>
#include <string>

namespace {

using namespace oeme::core;

constexpr std::int32_t kBase = 11;
constexpr std::int32_t kQuote = 15;
constexpr std::int32_t kSpot = 241;
constexpr std::int32_t kFutures = 242;
constexpr std::int64_t kMid = 1'000;

[[noreturn]] void broken(const char* what, std::size_t step, const OrderCommand& cmd) {
    std::fprintf(stderr,
                 "command_fuzz: %s at command %zu (type %d, uid %lld, symbol %d, id %lld, price "
                 "%lld, size %lld, code %d)\n",
                 what, step, static_cast<int>(cmd.command), static_cast<long long>(cmd.uid),
                 cmd.symbol, static_cast<long long>(cmd.order_id),
                 static_cast<long long>(cmd.price), static_cast<long long>(cmd.size),
                 static_cast<int>(cmd.result_code));
    std::abort();
}

class Bytes {
public:
    explicit Bytes(std::span<const std::uint8_t> data) noexcept : data_{data} {}
    [[nodiscard]] std::uint8_t next() noexcept { return at_ < data_.size() ? data_[at_++] : 0; }
    [[nodiscard]] bool done() const noexcept { return at_ >= data_.size(); }

    [[nodiscard]] std::int64_t field(std::int64_t base, std::uint8_t span) noexcept {
        const std::uint8_t selector = next();
        if ((selector & 0x80U) != 0) {
            std::uint64_t raw = 0;
            for (int i = 0; i < 8; ++i) {
                raw = (raw << 8U) | next();
            }
            std::int64_t out = 0;
            std::memcpy(&out, &raw, sizeof(out));
            return out;
        }
        return base - 4 + static_cast<std::int64_t>(selector % span);
    }

    template <typename Enum>
    [[nodiscard]] Enum code(std::uint8_t named) noexcept {
        const std::uint8_t b = next();
        const auto raw = static_cast<std::int8_t>(b >= 0xF0U ? b : b % named);
        return static_cast<Enum>(raw);
    }

private:
    std::span<const std::uint8_t> data_;
    std::size_t at_ = 0;
};

constexpr std::array kCommands{
    OrderCommandType::PLACE_ORDER,
    OrderCommandType::PLACE_ORDER,
    OrderCommandType::PLACE_ORDER,
    OrderCommandType::CANCEL_ORDER,
    OrderCommandType::MOVE_ORDER,
    OrderCommandType::REDUCE_ORDER,
    OrderCommandType::CANCEL_ALL_ORDERS,
    OrderCommandType::ORDER_BOOK_REQUEST,
    OrderCommandType::SET_MARK_PRICE,
    OrderCommandType::LIQUIDATE,
    OrderCommandType::TIME_TICK,
    OrderCommandType::ADD_USER,
    OrderCommandType::BALANCE_ADJUSTMENT,
    OrderCommandType::SUSPEND_USER,
    OrderCommandType::RESUME_USER,
    OrderCommandType::MOVE_SYMBOL,
    OrderCommandType::SET_SYMBOL_STATUS,
    OrderCommandType::UNCROSS,
    OrderCommandType::SET_VOLATILITY_HALT,
    OrderCommandType::END_OF_DAY,
    OrderCommandType::INCREASE_ORDER,
    OrderCommandType::REPLACE_ORDER,
    OrderCommandType::CANCEL_ACCOUNT_ORDERS,
    OrderCommandType::CANCEL_SYMBOL_ORDERS,
    OrderCommandType::SET_ACCOUNT_CLASS,
    OrderCommandType::SET_ACCOUNT_CLASS_RULES,
    OrderCommandType::DELEVERAGE,
    OrderCommandType::FUNDING,
    OrderCommandType::SETTLE_SYMBOL,
    OrderCommandType::WITHDRAW_HOLD,
    OrderCommandType::WITHDRAW_SETTLE,
    OrderCommandType::WITHDRAW_CANCEL,
    OrderCommandType::BINARY_DATA_QUERY,
    OrderCommandType::BINARY_DATA_COMMAND,
    OrderCommandType::PERSIST_STATE_MATCHING,
    OrderCommandType::PERSIST_STATE_RISK,
    OrderCommandType::GROUPING_CONTROL,
    OrderCommandType::NOP,
    OrderCommandType::RESET,
    OrderCommandType::SHUTDOWN_SIGNAL,
    OrderCommandType::RESERVED_COMPRESSED,
};

/// Mostly the two statuses an auction moves between; rarely halt, close, delist or an invalid one.
constexpr std::array<std::int64_t, 12> kStatusDraws{0, 3, 0, 3, 0, 3, 1, 2, 1, 2, 4, -1};

OrderCommand command_from(Bytes& in) {
    OrderCommand cmd{};
    const std::uint8_t type = in.next();
    cmd.command = type >= 0xF0U ? static_cast<OrderCommandType>(static_cast<std::int8_t>(in.next()))
                                : kCommands[type % kCommands.size()];
    cmd.uid = in.field(5, 8);
    cmd.order_id = in.field(17, 40);
    const std::uint8_t which = in.next();
    cmd.symbol = (which & 0x80U) != 0 ? static_cast<std::int32_t>(in.field(0, 255))
                 : (which & 3U) == 0  ? kSpot
                 : (which & 3U) == 1  ? kFutures
                 : (which & 3U) == 2  ? kQuote
                                      : kBase;
    cmd.price = in.field(kMid, 64);
    cmd.size = in.field(5, 24);
    cmd.reserve_bid_price = in.field(kMid + 16, 64);
    cmd.action = in.code<OrderAction>(2);
    cmd.order_type = in.code<OrderType>(8);
    cmd.post_only = (in.next() & 1U) != 0;
    cmd.stp = in.code<SelfTradePrevention>(5);
    const std::uint8_t extras = in.next();
    if ((extras & 1U) != 0) {
        cmd.display_size = in.field(3, 8);
    }
    if ((extras & 2U) != 0) {
        cmd.stop_price = in.field(kMid, 64);
    }
    if ((extras & 4U) != 0) {
        cmd.expire_time = in.field(40, 64);
    }
    if ((extras & 8U) != 0) {
        cmd.timestamp = in.field(40, 64);
    }
    if ((extras & 16U) != 0) {
        cmd.session_id = static_cast<std::int32_t>(in.field(2, 4));
        cmd.client_seq = in.field(5, 16);
    }
    if ((extras & 32U) != 0) {
        cmd.user_cookie = static_cast<std::int32_t>(in.field(0, 255));
        cmd.service_flags = static_cast<std::int32_t>(in.field(0, 4));
    }
    if ((cmd.command == OrderCommandType::SET_SYMBOL_STATUS
         || cmd.command == OrderCommandType::UNCROSS)
        && cmd.size >= 1 && cmd.size <= 24) {
        cmd.size = kStatusDraws[static_cast<std::size_t>(cmd.size) % kStatusDraws.size()];
    }
    if (cmd.command == OrderCommandType::SET_VOLATILITY_HALT && cmd.price >= kMid - 4
        && cmd.price < kMid + 60) {
        // A band of 0 (off) to 6.3%, narrow enough for the fuzzed prices to trip it.
        cmd.price = (cmd.price - (kMid - 4)) * 10;
    }
    if (cmd.command == OrderCommandType::BINARY_DATA_QUERY && cmd.user_cookie > 0) {
        // The core numbers its own report queries from 1; a caller's ids must not collide.
        cmd.user_cookie = -cmd.user_cookie;
    }
    return cmd;
}

void funded(ExchangeCore& core) {
    std::int64_t transaction = 1;
    for (std::int64_t uid = 1; uid <= 4; ++uid) {
        OrderCommand user{};
        user.command = OrderCommandType::ADD_USER;
        user.uid = uid;
        core.process_service(user);
        for (const std::int32_t currency : {kBase, kQuote}) {
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = currency;
            deposit.price = 1'000'000'000;
            deposit.order_id = transaction++;
            deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
            core.process_service(deposit);
        }
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    Bytes in{{data, size}};
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    config.event_pool_capacity = 1U << 12U;
    ExchangeCore core{config};
    CoreSymbolSpecification spot{.base_scale_k = 10,
                                 .quote_scale_k = 1,
                                 .taker_fee = 2,
                                 .maker_fee = 1,
                                 .symbol_id = kSpot,
                                 .base_currency = kBase,
                                 .quote_currency = kQuote,
                                 .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
    spot.band_bps = 2'000;
    CoreSymbolSpecification futures = spot;
    futures.symbol_id = kFutures;
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.margin_buy = 200;
    futures.margin_sell = 250;
    futures.maintenance_margin_bps = 5'000;
    if (core.add_symbol(spot) != CommandResultCode::SUCCESS
        || core.add_symbol(futures) != CommandResultCode::SUCCESS) {
        std::fprintf(stderr, "command_fuzz: the symbols were refused\n");
        std::abort();
    }
    funded(core);

    // The accounts a fuzzed uid names unless its selector draws 64 bits (Bytes::field(5, 8)).
    constexpr std::array<std::int64_t, 8> kFollowed{1, 2, 3, 4, 5, 6, 7, 8};
    MoneyCheck money{[&core](std::int32_t symbol) { return core.symbols().find(symbol); }, false};
    {
        std::optional<MoneyState> first = money_state(core, kFollowed);
        if (!first.has_value()) {
            std::fprintf(stderr, "command_fuzz: no reports at the start\n");
            std::abort();
        }
        money.start(std::move(*first));
    }

    std::size_t step = 0;
    while (!in.done() && step < 256) {
        OrderCommand cmd = command_from(in);
        const bool client = (in.next() & 1U) != 0;
        OrderCommand sent = cmd;
        if (client) {
            core.process_client(sent);
        } else {
            core.process_service(sent);
        }
        if (sent.result_code == CommandResultCode::NEW) {
            broken("a command was not answered", step, sent);
        }
        if (!core.validate_internal_state()) {
            broken("the core's state does not validate", step, sent);
        }
        std::optional<MoneyState> state = money_state(core, kFollowed);
        if (!state.has_value()) {
            broken("no balance report", step, sent);
        }
        // A query's or binary command's chain is in the risk pool, which the check never reads.
        const std::optional<std::string> wrong =
            money.check(sent, EventPoolView{core.event_pool()}, std::move(*state));
        core.event_pool().release_chain(sent.matcher_event);
        if (wrong.has_value()) {
            std::fprintf(stderr, "command_fuzz: %s\n", wrong->c_str());
            broken("money moved where the command may not move it", step, sent);
        }
        ++step;
    }
    return 0;
}
