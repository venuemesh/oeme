// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "support/stream_feed.hpp"
#include "support/temp_folder.hpp"
#include <gtest/gtest.h>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <fstream>
#include <cstdio>
#include <span>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>
#include <algorithm>
#include <atomic>
#include <csignal>
#include <functional>
#include <new>
#include <sys/mman.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace oeme::core::persistence_testing {

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kSymbolCount = 8;
constexpr std::int32_t kFirstSymbol = 240;
constexpr std::int64_t kFirstUid = 100;
constexpr std::int64_t kUsers = 12;

inline CoreSymbolSpecification symbol_at(std::int32_t index) {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kFirstSymbol + index,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

struct Observed {
    std::map<std::int64_t, StateHash> profiles;
    std::map<std::int32_t, StateHash> books;
    std::map<std::int32_t, std::int64_t> fees;
    std::size_t profile_count = 0;
    std::size_t book_count = 0;

    friend bool operator==(const Observed&, const Observed&) = default;
};

inline void expect_same(const Observed& expected,
                        const Observed& actual,
                        const std::string& where) {
    EXPECT_EQ(actual.profile_count, expected.profile_count) << where << ": user count";
    EXPECT_EQ(actual.book_count, expected.book_count) << where << ": book count";
    EXPECT_EQ(actual.fees, expected.fees) << where << ": fee income";

    for (const auto& [uid, hash] : expected.profiles) {
        const auto found = actual.profiles.find(uid);
        ASSERT_NE(found, actual.profiles.end()) << where << ": uid " << uid << " is missing";
        EXPECT_EQ(found->second, hash) << where << ": uid " << uid;
    }
    for (const auto& [symbol, hash] : expected.books) {
        const auto found = actual.books.find(symbol);
        ASSERT_NE(found, actual.books.end()) << where << ": symbol " << symbol << " is missing";
        EXPECT_EQ(found->second, hash) << where << ": symbol " << symbol;
    }
    EXPECT_EQ(actual.profiles.size(), expected.profiles.size()) << where;
    EXPECT_EQ(actual.books.size(), expected.books.size()) << where;
}

inline Observed observe(const PipelinedExchangeCore& core) {
    Observed out;
    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        if (const UserProfile* profile = core.profile(uid)) {
            out.profiles[uid] = profile->state_hash();
        }
    }
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        if (const OrderBook* book = core.book(symbol)) {
            out.books[symbol] = book->state_hash();
        }
    }
    out.fees = core.merged_fees();
    out.profile_count = core.total_profiles();
    out.book_count = core.total_books();
    return out;
}

inline std::vector<OrderCommand> setup_stream() {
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
    return stream;
}

inline std::vector<OrderCommand> trading_stream(std::uint64_t seed,
                                                int count,
                                                std::int64_t first_id) {
    std::mt19937_64 rng{seed};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };

    std::vector<OrderCommand> stream;
    struct Live {
        std::int64_t id;
        std::int32_t symbol;
    };
    std::vector<Live> live;
    std::int64_t next_id = first_id;

    for (int i = 0; i < count; ++i) {
        const std::uint64_t roll = pick(100);
        OrderCommand cmd{};
        cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));

        if (live.size() < 8 || roll < 65) {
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
            cmd.order_id = next_id++;
            if (cmd.order_type == OrderType::GTC) {
                // Decided by the index, so that the generator's draws stay the same.
                if (i % 5 == 0) {
                    cmd.expire_time = 1'700'000'000'000 + i + 60 + (i % 7) * 25;
                }
                live.push_back({cmd.order_id, cmd.symbol});
            }
        } else {
            const std::size_t index = pick(live.size());
            cmd.order_id = live[index].id;
            cmd.symbol = live[index].symbol;
            if (roll < 78) {
                cmd.command = OrderCommandType::CANCEL_ORDER;
                live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
            } else if (roll < 90) {
                cmd.command = OrderCommandType::REDUCE_ORDER;
                cmd.size = 1 + static_cast<std::int64_t>(pick(6));
            } else {
                cmd.command = OrderCommandType::MOVE_ORDER;
                cmd.price = 1'000 + static_cast<std::int64_t>(pick(50));
            }
        }
        cmd.timestamp = 1'700'000'000'000 + i;
        stream.push_back(cmd);

        if (i % 40 == 39) {
            for (std::int32_t s = 0; s < kSymbolCount; ++s) {
                OrderCommand tick{};
                tick.command = OrderCommandType::TIME_TICK;
                tick.symbol = kFirstSymbol + s;
                tick.timestamp = cmd.timestamp;
                stream.push_back(tick);
            }
        }
    }
    return stream;
}

inline std::unique_ptr<PipelinedExchangeCore> make_core(SnapshotStorage& storage,
                                                        std::int32_t risk_shards,
                                                        std::int32_t matching_shards,
                                                        bool group_commit = false,
                                                        std::size_t compressors = 0) {
    auto core = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                             .matching_shards = matching_shards,
                                             .risk_shards = risk_shards,
                                             .journaling_enabled = true,
                                             .group_commit = group_commit,
                                             .journal_compressors = compressors,
                                             .msgs_in_group_limit = 64});
    core->set_storage(storage);
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_EQ(core->add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }
    return core;
}

inline void run(PipelinedExchangeCore& core, const std::vector<OrderCommand>& stream) {
    std::int64_t last = -1;
    testing::PipelinedFeed feed{core};
    for (const OrderCommand& cmd : stream) {
        last = feed.send(cmd);
    }
    if (last >= 0) {
        EXPECT_TRUE(core.await(last));
    }
}

} // namespace oeme::core::persistence_testing
