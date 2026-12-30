// SPDX-License-Identifier: Apache-2.0

// Eight bytes per command over a small domain, so that ids collide and orders meet their owners.

#include "oeme/core/book/order_book_lean.hpp"
#include "oeme/core/book/order_book_naive.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <span>

namespace {

using namespace oeme::core;

constexpr std::int32_t kSymbol = 241;
constexpr std::int64_t kMid = 10'000;

[[noreturn]] void diverged(const char* what, std::size_t step) {
    std::fprintf(stderr, "book_differential_fuzz: the books differ at command %zu: %s\n", step,
                 what);
    std::abort();
}

class Bytes {
public:
    explicit Bytes(std::span<const std::uint8_t> data) noexcept : data_{data} {}
    [[nodiscard]] std::uint8_t next() noexcept { return at_ < data_.size() ? data_[at_++] : 0; }
    [[nodiscard]] bool done() const noexcept { return at_ >= data_.size(); }

private:
    std::span<const std::uint8_t> data_;
    std::size_t at_ = 0;
};

CoreSymbolSpecification symbol(Bytes& in) {
    const std::uint8_t kind = in.next();
    const std::uint8_t band = in.next();
    const std::uint8_t room = in.next();
    CoreSymbolSpecification spec{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 0,
        .maker_fee = 0,
        .symbol_id = kSymbol,
        .base_currency = 1,
        .quote_currency = 2,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
    if ((kind & 1U) != 0) {
        spec.type = SymbolType::FUTURES_CONTRACT;
        spec.margin_buy = 10;
        spec.margin_sell = 10;
    }
    spec.band_bps = (band & 1U) != 0 ? 25 * static_cast<std::int32_t>(1U + (band >> 3U)) : 0;
    spec.max_orders = room % 3 == 0 ? 2 + room % 32 : 0;
    return spec;
}

OrderCommand command(Bytes& in, std::int64_t& clock, std::int64_t& book_time) {
    const std::uint8_t what = in.next();
    const std::uint8_t id = in.next();
    const std::uint8_t who = in.next();
    const std::uint8_t at = in.next();
    const std::uint8_t lots = in.next();
    const std::uint8_t type = in.next();
    const std::uint8_t extra = in.next();
    const std::uint8_t extra2 = in.next();

    OrderCommand cmd{};
    cmd.symbol = kSymbol;
    cmd.order_id = 1 + (id & 31U);
    cmd.uid = 100 + (who & 3U);
    cmd.action = (who & 4U) != 0 ? OrderAction::BID : OrderAction::ASK;
    cmd.price = kMid - 32 + (at & 63U);
    cmd.timestamp = ++clock;

    switch (what % 16) {
    default: {
        static constexpr OrderType kTypes[] = {
            OrderType::GTC,    OrderType::GTC,        OrderType::GTC,        OrderType::IOC,
            OrderType::FOK,    OrderType::FOK_BUDGET, OrderType::STOP_LIMIT, OrderType::STOP_MARKET,
            OrderType::MARKET, OrderType::IOC_BUDGET};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_type = kTypes[type % 10];
        cmd.size = 1 + (lots & 15U);
        cmd.stp = static_cast<SelfTradePrevention>((lots >> 4U) % 5U);
        cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price + (extra & 31U) : 0;
        if (cmd.order_type == OrderType::FOK_BUDGET) {
            cmd.price = cmd.size * cmd.price + static_cast<std::int64_t>(extra) - 128;
        } else if (cmd.order_type == OrderType::MARKET) {
            cmd.price = 0;
        }
        const unsigned spare = static_cast<unsigned>(id) >> 5U;
        const unsigned reduce_only = (type & 0x80U) != 0 ? order_flags::kReduceOnly : 0U;
        const unsigned day = (spare & 1U) != 0 ? order_flags::kDay : 0U;
        if (cmd.order_type == OrderType::STOP_LIMIT || cmd.order_type == OrderType::STOP_MARKET) {
            cmd.stop_price = kMid - 32 + (extra2 & 63U);
            const unsigned trailing = (spare & 2U) != 0 ? order_flags::kTrailing : 0U;
            const unsigned on_mark = (spare & 4U) != 0 ? order_flags::kMarkTrigger : 0U;
            cmd.order_flags = static_cast<std::uint8_t>(reduce_only | day | trailing | on_mark);
            if (trailing != 0) {
                cmd.stop_price = 1 + (extra2 & 15U);
            }
        } else if (cmd.order_type == OrderType::GTC) {
            cmd.order_flags = static_cast<std::uint8_t>(reduce_only | day);
        }
        if (cmd.order_type == OrderType::GTC) {
            cmd.post_only = (type & 0x10U) != 0;
            if ((type & 0x20U) != 0) {
                cmd.display_size = 1 + (extra2 & 7U);
            }
            if ((type & 0x40U) != 0) {
                cmd.expire_time = std::max<std::int64_t>(1, book_time + (extra2 & 31U) - 4);
            }
        }
        break;
    }
    case 7:
    case 8:
        cmd.command = OrderCommandType::CANCEL_ORDER;
        break;
    case 9:
        cmd.command = OrderCommandType::MOVE_ORDER;
        break;
    case 10:
        cmd.command = OrderCommandType::REDUCE_ORDER;
        cmd.size = static_cast<std::int64_t>(lots & 31U) - 2;
        break;
    case 11:
        cmd.command = OrderCommandType::INCREASE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.size = static_cast<std::int64_t>(lots & 15U);
        cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price + (extra & 31U) : 0;
        break;
    case 12:
        cmd.command = OrderCommandType::REPLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.size = static_cast<std::int64_t>(lots & 31U) - 16;
        cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price + (extra & 31U) : 0;
        break;
    case 13:
        if ((who & 8U) != 0) {
            cmd.command = OrderCommandType::SET_MARK_PRICE;
            cmd.result_code = CommandResultCode::SUCCESS; // as R1 leaves an accepted mark
            break;
        }
        cmd.command = OrderCommandType::TIME_TICK;
        book_time += (extra & 1U) != 0 ? static_cast<std::int64_t>(extra >> 1U) : 0;
        cmd.timestamp = book_time;
        break;
    case 14:
        cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        cmd.size = extra % 4; // 3 is not a status
        break;
    case 15:
        if ((who & 8U) != 0) {
            cmd.command = OrderCommandType::END_OF_DAY; // the router's part, run by the caller
            break;
        }
        cmd.command = (extra & 1U) != 0 ? OrderCommandType::CANCEL_ALL_ORDERS
                                        : OrderCommandType::CANCEL_SYMBOL_ORDERS;
        break;
    }
    return cmd;
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    Bytes in{std::span<const std::uint8_t>{data, size}};
    const CoreSymbolSpecification spec = symbol(in);
    const std::uint8_t stp = in.next();

    MatcherEventPool naive_pool{256};
    MatcherEventPool lean_pool{256};
    OrderBookNaive naive{spec, naive_pool};
    OrderBookLean lean{spec, lean_pool};
    const auto mode = static_cast<SelfTradePrevention>(1 + stp % 4);
    naive.set_self_trade_prevention(mode);
    lean.set_self_trade_prevention(mode);

    std::int64_t clock = 0;
    std::int64_t book_time = 0;
    for (std::size_t step = 0; !in.done() && step < 4'096; ++step) {
        OrderCommand naive_cmd = command(in, clock, book_time);
        OrderCommand lean_cmd = naive_cmd;
        CommandResultCode a = CommandResultCode::SUCCESS;
        CommandResultCode b = CommandResultCode::SUCCESS;
        if (naive_cmd.command == OrderCommandType::END_OF_DAY) {
            EventChain naive_chain;
            EventChain lean_chain;
            naive.end_of_day(naive_chain);
            lean.end_of_day(lean_chain);
            naive_cmd.matcher_event = naive_chain.head();
            lean_cmd.matcher_event = lean_chain.head();
        } else {
            a = naive.process(naive_cmd);
            b = lean.process(lean_cmd);
        }
        if (a != b) {
            diverged("result code", step);
        }
        if (naive_cmd.action != lean_cmd.action) {
            diverged("side written back", step);
        }
        EventRef x = naive_cmd.matcher_event;
        EventRef y = lean_cmd.matcher_event;
        while (x != kNoEvent && y != kNoEvent) {
            if (naive_pool[x].state_hash() != lean_pool[y].state_hash()) {
                diverged("event", step);
            }
            x = naive_pool[x].next;
            y = lean_pool[y].next;
        }
        if (x != y) {
            diverged("number of events", step);
        }
        naive_pool.release_chain(naive_cmd.matcher_event);
        lean_pool.release_chain(lean_cmd.matcher_event);
        if (step % 8 == 0 || in.done()) {
            if (!naive.validate_internal_state() || !lean.validate_internal_state()) {
                diverged("internal state", step);
            }
            if (naive.state_hash() != lean.state_hash()) {
                diverged("state hash", step);
            }
        }
    }
    return 0;
}
