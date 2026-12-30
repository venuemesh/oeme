// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSymbols[] = {240, 241, 242, 243};
constexpr std::int64_t kUser = 7;

CoreSymbolSpecification spot(std::int32_t id) {
    return CoreSymbolSpecification{.base_scale_k = 1,
                                   .quote_scale_k = 1,
                                   .taker_fee = 0,
                                   .maker_fee = 0,
                                   .symbol_id = id,
                                   .base_currency = 11,
                                   .quote_currency = 15,
                                   .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
}

struct Seen {
    std::int8_t shard;
    std::int64_t sequence;
    std::int32_t symbol;
    OrderCommandType command;
};

std::vector<OrderCommand> stream(std::int64_t first_id, int count) {
    std::vector<OrderCommand> out;
    for (int i = 0; i < count; ++i) {
        OrderCommand cmd{};
        cmd.command = i % 3 == 2 ? OrderCommandType::CANCEL_ORDER : OrderCommandType::PLACE_ORDER;
        cmd.uid = kUser;
        cmd.symbol = kSymbols[(i * 7 + i / 5) % 4];
        cmd.order_id = first_id + i;
        cmd.action = OrderAction::ASK;
        cmd.price = 1'000 + i % 9;
        cmd.size = 1;
        out.push_back(cmd);
        if (i % 50 == 49) {
            OrderCommand nop{};
            nop.command = OrderCommandType::NOP;
            out.push_back(nop);
        }
    }
    return out;
}

void expect_gap_free(const std::vector<Seen>& seen,
                     std::map<std::int8_t, std::int64_t>& last,
                     const std::map<std::int32_t, std::int8_t>& shard_of) {
    for (const Seen& s : seen) {
        if (!MatchingEngineRouter::routes_by_symbol(s.command)) {
            EXPECT_EQ(s.shard, -1);
            EXPECT_EQ(s.sequence, 0);
            continue;
        }
        ASSERT_GE(s.shard, 0);
        if (const auto it = shard_of.find(s.symbol); it != shard_of.end()) {
            EXPECT_EQ(s.shard, it->second) << "symbol " << s.symbol;
        }
        ASSERT_EQ(s.sequence, last[s.shard] + 1) << "shard " << static_cast<int>(s.shard);
        last[s.shard] = s.sequence;
    }
}

class ShardSequence : public ::testing::Test {
protected:
    MemorySnapshotStorage storage;
    std::vector<Seen> seen;

    std::unique_ptr<PipelinedExchangeCore> make_core() {
        auto core = std::make_unique<PipelinedExchangeCore>(
            ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                                 .matching_shards = 2,
                                                 .risk_shards = 2,
                                                 .journaling_enabled = true});
        core->set_storage(storage);
        for (const std::int32_t symbol : kSymbols) {
            EXPECT_EQ(core->add_symbol(spot(symbol)), C::SUCCESS);
        }
        core->set_results_handler([this](const OrderCommand& cmd, const EventPoolView&) {
            seen.push_back(Seen{cmd.matching_shard, cmd.shard_sequence(), cmd.symbol, cmd.command});
        });
        return core;
    }

    void run(PipelinedExchangeCore& core, const std::vector<OrderCommand>& cmds) {
        std::int64_t last = -1;
        for (const OrderCommand& cmd : cmds) {
            last = core.submit_service(cmd);
        }
        ASSERT_TRUE(core.await(last));
    }
};

TEST_F(ShardSequence, EachShardNumbersItsOwnCommandsWithoutAGap) {
    ASSERT_TRUE(storage.start_journal(0));
    auto core = make_core();
    core->start();
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = kUser;
    run(*core, {add});
    run(*core, stream(1, 600));
    core->stop();

    std::map<std::int8_t, std::int64_t> last;
    std::map<std::int32_t, std::int8_t> shard_of;
    for (const Seen& s : seen) {
        if (s.shard >= 0) {
            shard_of.emplace(s.symbol, s.shard);
        }
    }
    ASSERT_NO_FATAL_FAILURE(expect_gap_free(seen, last, shard_of));
    EXPECT_EQ(last.size(), 2U) << "both shards had commands";
    EXPECT_EQ(last[0] + last[1], 600) << "every command routed by its symbol was numbered once";
}

TEST_F(ShardSequence, AfterARestartEachShardGoesOnFromWhereItWas) {
    ASSERT_TRUE(storage.start_journal(0));
    std::map<std::int8_t, std::int64_t> last;
    std::map<std::int32_t, std::int8_t> shard_of;
    {
        auto core = make_core();
        core->start();
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = kUser;
        run(*core, {add});
        run(*core, stream(1, 300));
        ASSERT_EQ(core->snapshot(5'001, 1), C::SUCCESS);
        run(*core, stream(10'000, 200));
        core->stop();
    }
    ASSERT_NO_FATAL_FAILURE(expect_gap_free(seen, last, shard_of));

    seen.clear();
    auto restored = make_core();
    ASSERT_TRUE(restored->recover(5'001));
    restored->start();
    run(*restored, stream(20'000, 150));
    restored->stop();
    ASSERT_NO_FATAL_FAILURE(expect_gap_free(seen, last, shard_of));
    EXPECT_EQ(last[0] + last[1], 650);
}

TEST(ShardSequenceSingleThreaded, OneShardNumbersEveryCommandRoutedBySymbol) {
    ExchangeCore core{ExchangeCoreConfig{}};
    for (const std::int32_t symbol : kSymbols) {
        ASSERT_EQ(core.add_symbol(spot(symbol)), C::SUCCESS);
    }
    std::vector<Seen> seen;
    core.set_results_handler([&seen](const OrderCommand& cmd, const EventPoolView&) {
        seen.push_back(Seen{cmd.matching_shard, cmd.shard_sequence(), cmd.symbol, cmd.command});
    });
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = kUser;
    core.process_service(add);
    for (OrderCommand cmd : stream(1, 100)) {
        core.process_service(cmd);
    }
    std::map<std::int8_t, std::int64_t> last;
    const std::map<std::int32_t, std::int8_t> all_on_zero{{240, 0}, {241, 0}, {242, 0}, {243, 0}};
    ASSERT_NO_FATAL_FAILURE(expect_gap_free(seen, last, all_on_zero));
    EXPECT_EQ(last[0], 100);
}

} // namespace
} // namespace oeme::core
