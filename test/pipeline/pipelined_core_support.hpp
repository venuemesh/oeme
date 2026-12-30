// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "support/stream_feed.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <map>
#include <memory>
#include <thread>
#include <random>
#include <set>
#include <string>
#include <vector>
#include <gtest/gtest.h>

namespace oeme::core::pipelined_testing {

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;

constexpr std::int32_t kSymbolCount = 8;
constexpr std::int32_t kFirstSymbol = 240;

inline CoreSymbolSpecification symbol_at(std::int32_t index) {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = index == kSymbolCount - 1 ? -1 : 1,
        .symbol_id = kFirstSymbol + index,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

struct Outcome {
    CommandResultCode code = CommandResultCode::NEW;
    OrderAction action = OrderAction::ASK;
    std::vector<StateHash> events;
};

struct Snapshot {
    std::map<std::int64_t, StateHash> profiles;
    std::map<std::int32_t, StateHash> books;
    std::map<std::int32_t, std::int64_t> fees;
    std::size_t profile_count = 0;
    std::size_t book_count = 0;

    friend bool operator==(const Snapshot&, const Snapshot&) = default;
};

inline Outcome capture(const OrderCommand& cmd, const EventPoolView& pool) {
    Outcome outcome;
    outcome.code = cmd.result_code;
    outcome.action = cmd.action;
    for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
        outcome.events.push_back(pool[ref].state_hash());
    }
    return outcome;
}

/// Not the standard distributions: their values differ across implementations.
inline std::vector<OrderCommand> make_stream(std::uint64_t seed, int trading_commands) {
    std::mt19937_64 rng{seed};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };

    constexpr std::int64_t kFirstUid = 100;
    constexpr std::int64_t kUsers = 12;

    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;

    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        stream.push_back(add);

        for (const std::int32_t currency : {kXbt, kUsd}) {
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = currency;
            deposit.price = currency == kXbt ? 2'000'000 : 400'000'000;
            deposit.order_id = transaction++;
            deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
            stream.push_back(deposit);
        }
    }

    std::int64_t next_order_id = 1;
    struct Live {
        std::int64_t id;
        std::int32_t symbol;
    };
    std::vector<Live> live;

    for (int i = 0; i < trading_commands; ++i) {
        const std::uint64_t roll = pick(100);
        OrderCommand cmd{};
        cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));

        if (live.size() < 8 || roll < 62) {
            const auto action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            const std::int64_t price = 1'000 + static_cast<std::int64_t>(pick(50));
            cmd.symbol = kFirstSymbol + static_cast<std::int32_t>(pick(kSymbolCount));
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.action = action;
            cmd.order_type = pick(14) == 0 ? OrderType::IOC : OrderType::GTC;
            cmd.price = price;
            cmd.size = 1 + static_cast<std::int64_t>(pick(8));
            cmd.reserve_bid_price =
                action == OrderAction::BID ? price + static_cast<std::int64_t>(pick(40)) : 0;
            cmd.order_id = next_order_id++;
            if (cmd.order_type == OrderType::GTC) {
                const std::uint64_t shape = pick(10);
                if (shape == 0) {
                    cmd.order_type = pick(2) == 0 ? OrderType::STOP_LIMIT : OrderType::STOP_MARKET;
                    cmd.stop_price = price + static_cast<std::int64_t>(pick(21)) - 10;
                } else if (shape == 1) {
                    cmd.size += 10;
                    cmd.display_size = 1 + static_cast<std::int64_t>(pick(4));
                }
                // Drawn from the index, so that the generator's draws stay the same.
                if (i % 5 == 0) {
                    cmd.expire_time = i + 1 + 100 + (i % 7) * 30;
                }
                live.push_back({cmd.order_id, cmd.symbol});
            }
        } else {
            const std::size_t index = pick(live.size());
            cmd.order_id = live[index].id;
            cmd.symbol = live[index].symbol;
            if (roll < 76) {
                cmd.command = OrderCommandType::CANCEL_ORDER;
                live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
            } else if (roll < 89) {
                cmd.command = OrderCommandType::REDUCE_ORDER;
                cmd.size = 1 + static_cast<std::int64_t>(pick(6));
            } else {
                cmd.command = OrderCommandType::MOVE_ORDER;
                cmd.price = 1'000 + static_cast<std::int64_t>(pick(50));
            }
        }

        cmd.timestamp = i + 1;
        stream.push_back(cmd);

        if (i % 40 == 39) {
            for (std::int32_t s = 0; s < kSymbolCount; ++s) {
                OrderCommand tick{};
                tick.command = OrderCommandType::TIME_TICK;
                tick.symbol = kFirstSymbol + s;
                tick.timestamp = i + 1;
                stream.push_back(tick);
            }
        }

        if (i % 97 == 0) {
            OrderCommand nop{};
            nop.command = OrderCommandType::NOP;
            nop.timestamp = i + 1;
            stream.push_back(nop);
        }
    }

    return stream;
}

inline std::set<std::int64_t> uids_of(const std::vector<OrderCommand>& stream) {
    std::set<std::int64_t> uids;
    for (const OrderCommand& cmd : stream) {
        uids.insert(cmd.uid);
    }
    return uids;
}

inline std::vector<Outcome> run_synchronous(const std::vector<OrderCommand>& stream,
                                            Snapshot& state) {
    std::vector<Outcome> outcomes;
    outcomes.reserve(stream.size());

    ExchangeCore core;
    core.set_results_handler([&outcomes](const OrderCommand& cmd, const EventPoolView& pool) {
        outcomes.push_back(capture(cmd, pool));
    });
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }

    testing::SyncFeed feed{core};
    for (const OrderCommand& cmd : stream) {
        feed.send(cmd);
    }

    for (const std::int64_t uid : uids_of(stream)) {
        if (const UserProfile* profile = core.users().find(uid)) {
            state.profiles[uid] = profile->state_hash();
        }
    }
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        if (const OrderBook* book = core.matching().book(symbol)) {
            state.books[symbol] = book->state_hash();
        }
    }
    core.risk().for_each_fee(
        [&state](std::int32_t currency, std::int64_t amount) { state.fees[currency] = amount; });
    state.profile_count = core.users().profile_count();
    state.book_count = core.matching().symbol_count();

    return outcomes;
}

struct PipelineShape {
    std::int32_t risk_shards = 1;
    std::int32_t matching_shards = 1;
    std::size_t ring_size = 256;
    CoreWaitStrategy strategy = CoreWaitStrategy::BLOCKING;
    std::size_t batch = 1;
};

/// The ring is small on purpose: one that never fills never exercises back-pressure.
inline std::vector<Outcome> run_pipelined(const std::vector<OrderCommand>& stream,
                                          Snapshot& state,
                                          PipelineShape shape,
                                          std::size_t* events_left = nullptr) {
    std::vector<Outcome> outcomes;
    outcomes.reserve(stream.size());

    // Groups capped at a quarter of the ring, so that R2, which advances only at a group boundary,
    // is never what producers wait for while it waits for them.
    PipelinedExchangeCore core{
        {},
        {.ring_buffer_size = shape.ring_size,
         .wait_strategy = shape.strategy,
         .matching_shards = shape.matching_shards,
         .risk_shards = shape.risk_shards,
         .msgs_in_group_limit = static_cast<std::int64_t>(shape.ring_size / 4)}};
    core.set_results_handler([&outcomes](const OrderCommand& cmd, const EventPoolView& pool) {
        outcomes.push_back(capture(cmd, pool));
    });
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }

    core.start();
    std::int64_t last = -1;
    {
        testing::PipelinedFeed feed{core};
        std::vector<OrderCommand> pending;
        const auto flush = [&] {
            if (!pending.empty()) {
                last = core.submit_service(std::span<const OrderCommand>{pending});
                EXPECT_GE(last, 0);
                pending.clear();
            }
        };
        for (const OrderCommand& cmd : stream) {
            if (shape.batch <= 1) {
                last = feed.send(cmd);
            } else if (cmd.command == OrderCommandType::TIME_TICK) {
                flush();
                last = feed.send(cmd);
            } else {
                pending.push_back(cmd);
                if (pending.size() == shape.batch) {
                    flush();
                }
            }
        }
        flush();
    }
    EXPECT_TRUE(core.await(last)) << "the pipeline stopped before the stream finished";
    core.stop();

    if (outcomes.size() == stream.size() + 1) {
        outcomes.pop_back();
    }

    EXPECT_FALSE(core.failed()) << core.failure().what;
    EXPECT_TRUE(core.validate_internal_state());

    for (const std::int64_t uid : uids_of(stream)) {
        if (const UserProfile* profile = core.profile(uid)) {
            state.profiles[uid] = profile->state_hash();
        }
    }
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        if (const OrderBook* book = core.book(symbol)) {
            state.books[symbol] = book->state_hash();
        }
    }
    state.fees = core.merged_fees();
    state.profile_count = core.total_profiles();
    state.book_count = core.total_books();

    if (events_left != nullptr) {
        *events_left = core.events_in_use();
    }
    return outcomes;
}

inline void expect_same(const std::vector<Outcome>& oracle,
                        const std::vector<Outcome>& actual,
                        const std::vector<OrderCommand>& stream) {
    ASSERT_EQ(actual.size(), oracle.size());
    for (std::size_t i = 0; i < oracle.size(); ++i) {
        const std::string where = "command " + std::to_string(i) + " ("
                                  + std::string{name(stream[i].command)}
                                  + " symbol=" + std::to_string(stream[i].symbol)
                                  + " uid=" + std::to_string(stream[i].uid) + ")";
        ASSERT_EQ(actual[i].code, oracle[i].code) << where;
        ASSERT_EQ(actual[i].action, oracle[i].action) << where << ", side written back";
        ASSERT_EQ(actual[i].events, oracle[i].events) << where << ", event chain";
    }
}

} // namespace oeme::core::pipelined_testing
