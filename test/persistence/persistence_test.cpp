// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/config_fingerprint.hpp"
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
#include "persistence/persistence_support.hpp"

namespace oeme::core {
namespace {

using namespace persistence_testing;

class Persistence : public ::testing::TestWithParam<std::pair<std::int32_t, std::int32_t>> {};

TEST_P(Persistence, ARestartFromASnapshotAndItsJournalLandsWhereTheCoreWas) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    Observed before;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();

        run(*core, setup_stream());
        run(*core, trading_stream(0xA11CE, 1'200, 1));

        ASSERT_EQ(core->snapshot(7'001, 1'700'000'999'000), CommandResultCode::SUCCESS);

        run(*core, trading_stream(0xBEE, 800, 100'000));

        // Observed after the stop: `await` does not wait for settlement, the shutdown drain does.
        core->stop();
        before = observe(*core);
        EXPECT_FALSE(core->failed()) << core->failure().what;
    }

    // One file per shard, plus the two session tables and the snapshot's descriptor.
    EXPECT_EQ(storage.snapshot_count(),
              static_cast<std::size_t>(risk_shards + matching_shards + 3));

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'001)) << "the core would not start from its own files";

    const Observed after = observe(*restored);
    ASSERT_NO_FATAL_FAILURE(expect_same(before, after, std::string{"after replay"}));
    EXPECT_TRUE(restored->validate_internal_state());

    restored->start();
    const auto balances = restored->total_balance_report();
    ASSERT_TRUE(balances.has_value());
    EXPECT_TRUE(balances->identity_holds());
    restored->stop();
}

TEST_P(Persistence, ARestartWithoutTheJournalLandsAtTheSnapshotPoint) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    Observed at_snapshot;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0xA11CE, 1'000, 1));

        ASSERT_EQ(core->snapshot(7'002, 5'000), CommandResultCode::SUCCESS);
        at_snapshot = observe(*core);

        run(*core, trading_stream(0xBEE, 500, 100'000));
        core->stop();
        EXPECT_NE(observe(*core), at_snapshot) << "part two changed nothing, so it proves nothing";
    }

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'002, /*replay_journal=*/false));
    ASSERT_NO_FATAL_FAILURE(
        expect_same(at_snapshot, observe(*restored), std::string{"at the snapshot point"}));
}

TEST_P(Persistence, TwoConsecutiveSnapshotsBothWork) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    Observed after_second;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0xA11CE, 600, 1));

        ASSERT_EQ(core->snapshot(8'001, 1'000), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xBEE, 600, 100'000));

        ASSERT_EQ(core->snapshot(8'002, 2'000), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xCAFE, 400, 200'000));

        core->stop();
        after_second = observe(*core);
    }

    auto from_second = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(from_second->recover(8'002));
    ASSERT_NO_FATAL_FAILURE(
        expect_same(after_second, observe(*from_second), std::string{"from the second"}));
}

TEST_P(Persistence, ASnapshotTakenWithATransferHalfArrivedRestoresIt) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    AddSymbolsCommand add;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        CoreSymbolSpecification spec = symbol_at(i);
        spec.symbol_id += 1'000;
        add.symbols.push_back(spec);
    }
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(serialize(add)));
    ASSERT_GT(frames.size(), 1U);

    const auto frame_command = [&frames](std::size_t i) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = 4'242;
        cmd.symbol = i + 1 == frames.size() ? -1 : 0;
        cmd.order_id = frames[i].words[0];
        cmd.price = frames[i].words[1];
        cmd.reserve_bid_price = frames[i].words[2];
        cmd.size = frames[i].words[3];
        cmd.uid = frames[i].words[4];
        return cmd;
    };

    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());

        for (std::size_t i = 0; i + 1 < frames.size(); ++i) {
            EXPECT_TRUE(core->await(core->submit_service(frame_command(i))));
        }

        ASSERT_EQ(core->snapshot(9'001, 3'000), CommandResultCode::SUCCESS);
        core->stop();
    }

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(9'001));
    restored->start();

    EXPECT_TRUE(restored->await(restored->submit_service(frame_command(frames.size() - 1))));
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_NE(restored->book(kFirstSymbol + i + 1'000), nullptr)
            << "symbol " << (kFirstSymbol + i + 1'000) << " did not arrive";
    }
    restored->stop();
}

INSTANTIATE_TEST_SUITE_P(RiskByMatching,
                         Persistence,
                         ::testing::Values(std::pair{1, 1},
                                           std::pair{1, 2},
                                           std::pair{1, 4},
                                           std::pair{2, 1},
                                           std::pair{2, 2},
                                           std::pair{2, 4}));

std::vector<OrderCommand> with_moves(const std::vector<OrderCommand>& stream,
                                     std::int32_t shards,
                                     std::uint64_t seed) {
    std::mt19937_64 rng{seed};
    std::vector<OrderCommand> out;
    for (std::size_t i = 0; i < stream.size(); ++i) {
        out.push_back(stream[i]);
        if (i % 20 == 19) {
            OrderCommand move{};
            move.command = OrderCommandType::MOVE_SYMBOL;
            move.symbol = kFirstSymbol + static_cast<std::int32_t>(rng() % kSymbolCount);
            move.size = static_cast<std::int64_t>(rng() % static_cast<std::uint64_t>(shards));
            move.timestamp = stream[i].timestamp;
            out.push_back(move);
        }
    }
    return out;
}

TEST_P(Persistence, BooksThatMovedComeBackWhereTheyWereAndGoOnMoving) {
    const auto [risk_shards, matching_shards] = GetParam();
    const std::vector<OrderCommand> part1 =
        with_moves(trading_stream(0xA11CE, 1'200, 1), matching_shards, 1);
    const std::vector<OrderCommand> part2 =
        with_moves(trading_stream(0xBEE, 800, 100'000), matching_shards, 2);
    const std::vector<OrderCommand> part3 =
        with_moves(trading_stream(0xC0DE, 600, 200'000), matching_shards, 3);

    MemorySnapshotStorage straight_storage;
    ASSERT_TRUE(straight_storage.start_journal(0));
    Observed straight;
    {
        auto core = make_core(straight_storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        run(*core, part1);
        run(*core, part2);
        run(*core, part3);
        core->stop();
        straight = observe(*core);
        EXPECT_FALSE(core->failed()) << core->failure().what;
    }

    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        run(*core, part1);
        ASSERT_EQ(core->snapshot(7'001, 1'700'000'999'000), CommandResultCode::SUCCESS);
        run(*core, part2);
        core->stop();
        EXPECT_FALSE(core->failed()) << core->failure().what;
    }

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'001));
    EXPECT_TRUE(restored->validate_internal_state());
    restored->start();
    run(*restored, part3);
    restored->stop();
    EXPECT_FALSE(restored->failed()) << restored->failure().what;
    ASSERT_NO_FATAL_FAILURE(
        expect_same(straight, observe(*restored), std::string{"after moving on"}));
    EXPECT_TRUE(restored->validate_internal_state());
}

TEST_P(Persistence, ReplaySettlesAtTheGroupBoundariesTheLiveCoreUsed) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    // 1 * (1000 * 10 + 2): one bid of one lot at 1000.
    constexpr std::int64_t kOneOrder = 10'002;

    std::vector<OrderCommand> setup;
    std::vector<OrderCommand> rest;
    std::vector<OrderCommand> churn;
    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        setup.push_back(add);

        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kUsd;
        deposit.price = kOneOrder;
        deposit.order_id = 1;
        setup.push_back(deposit);

        OrderCommand bid{};
        bid.command = OrderCommandType::PLACE_ORDER;
        bid.uid = uid;
        bid.order_id = uid * 10;
        bid.symbol = kFirstSymbol + static_cast<std::int32_t>(uid % kSymbolCount);
        bid.action = OrderAction::BID;
        bid.order_type = OrderType::GTC;
        bid.price = 1'000;
        bid.reserve_bid_price = 1'000;
        bid.size = 1;
        rest.push_back(bid);

        OrderCommand cancel = bid;
        cancel.command = OrderCommandType::CANCEL_ORDER;
        churn.push_back(cancel);

        OrderCommand again = bid;
        again.order_id = uid * 10 + 1;
        churn.push_back(again);
    }

    Observed before;
    int refused = 0;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->set_results_handler([&refused](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.result_code == CommandResultCode::RISK_NSF) {
                ++refused;
            }
        });
        core->start();
        run(*core, setup);
        run(*core, rest);
        ASSERT_EQ(core->snapshot(7'101, 1), CommandResultCode::SUCCESS);
        run(*core, churn);
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    ASSERT_GT(refused, 0) << "no cancel shared a group with its re-placement";

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'101));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "after replay"));
}

constexpr std::int32_t kTightFutures = 900;

std::vector<OrderCommand> tight_stream(std::uint64_t seed, int count) {
    std::mt19937_64 rng{seed};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };
    const std::int32_t symbols[] = {kFirstSymbol, kFirstSymbol + 1, kTightFutures};

    std::vector<OrderCommand> stream;
    struct Live {
        std::int64_t uid;
        std::int64_t id;
        std::int32_t symbol;
    };
    std::vector<Live> live;
    std::int64_t next_id = 1;
    for (int i = 0; i < count; ++i) {
        OrderCommand cmd{};
        const std::uint64_t roll = pick(100);
        if (roll < 6) {
            cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
            cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));
            cmd.symbol = pick(3) == 0 ? kXbt : kUsd;
            const std::int64_t unit = cmd.symbol == kXbt ? 100 : 10'002;
            cmd.price = (pick(3) == 0 ? 1 : -1) * unit * (1 + static_cast<std::int64_t>(pick(2)));
            cmd.order_id = next_id++;
        } else if (roll < 7) {
            cmd.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
            cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));
            std::erase_if(live, [&cmd](const Live& order) { return order.uid == cmd.uid; });
        } else if (live.empty() || roll < 72) {
            const auto action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            const std::int64_t price = 995 + static_cast<std::int64_t>(pick(11));
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));
            cmd.symbol = symbols[pick(3)];
            cmd.action = action;
            cmd.order_type = pick(4) == 0 ? OrderType::IOC : OrderType::GTC;
            cmd.price = price;
            cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
            cmd.size = 1 + static_cast<std::int64_t>(pick(3));
            cmd.order_id = next_id++;
            if (cmd.order_type == OrderType::GTC) {
                live.push_back({cmd.uid, cmd.order_id, cmd.symbol});
            }
        } else {
            const std::size_t index = pick(live.size());
            cmd.command = OrderCommandType::CANCEL_ORDER;
            cmd.uid = live[index].uid;
            cmd.order_id = live[index].id;
            cmd.symbol = live[index].symbol;
            live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
        }
        cmd.timestamp = 1'700'000'000'000 + i;
        stream.push_back(cmd);
    }
    return stream;
}

TEST_P(Persistence, AnsweringAheadOfSettlementLandsWhereReplayDoes) {
    const auto [risk_shards, matching_shards] = GetParam();
    const CoreSymbolSpecification futures{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 2,
        .maker_fee = 1,
        .margin_buy = 9'000,
        .margin_sell = 9'000,
        .symbol_id = kTightFutures,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::FUTURES_CONTRACT,
    };
    for (const bool ahead : {true, false}) {
        SCOPED_TRACE(ahead ? "risk ahead" : "risk not ahead");
        MemorySnapshotStorage storage;
        ASSERT_TRUE(storage.start_journal(0));
        const auto make = [&](bool live_ahead) {
            ExchangeCoreConfig config;
            config.risk.margin_trading_enabled = true;
            auto core = std::make_unique<PipelinedExchangeCore>(
                config, PipelineConfig{.ring_buffer_size = 1'024,
                                       .matching_shards = matching_shards,
                                       .risk_shards = risk_shards,
                                       .journaling_enabled = true,
                                       .msgs_in_group_limit = 64,
                                       .l2_refresh_interval = std::chrono::microseconds{20},
                                       .risk_ahead = live_ahead});
            core->set_storage(storage);
            for (std::int32_t i = 0; i < 2; ++i) {
                EXPECT_EQ(core->add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
            }
            EXPECT_EQ(core->add_symbol(futures), CommandResultCode::SUCCESS);
            return core;
        };

        std::vector<OrderCommand> setup;
        for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
            OrderCommand add{};
            add.command = OrderCommandType::ADD_USER;
            add.uid = uid;
            setup.push_back(add);
            for (const std::int32_t currency : {kXbt, kUsd}) {
                OrderCommand deposit{};
                deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
                deposit.uid = uid;
                deposit.symbol = currency;
                // Four lots of either: 4 * 100, and 4 * (1000 * 10 + 2).
                deposit.price = currency == kXbt ? 400 : 40'008;
                deposit.order_id = currency;
                setup.push_back(deposit);
            }
        }

        Observed before;
        std::map<std::int32_t, int> refused;
        std::map<std::int32_t, int> accepted;
        int withdrawals_refused = 0;
        {
            auto core = make(ahead);
            core->set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
                if (cmd.command == OrderCommandType::BALANCE_ADJUSTMENT
                    && cmd.result_code
                           == CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF) {
                    ++withdrawals_refused;
                }
                if (cmd.command != OrderCommandType::PLACE_ORDER) {
                    return;
                }
                if (cmd.result_code == CommandResultCode::RISK_NSF) {
                    ++refused[cmd.symbol];
                } else if (cmd.result_code == CommandResultCode::SUCCESS) {
                    ++accepted[cmd.symbol];
                }
            });
            core->start();
            run(*core, setup);
            ASSERT_EQ(core->snapshot(7'201, 1), CommandResultCode::SUCCESS);
            run(*core, tight_stream(0xE160, 9'000));
            core->stop();
            before = observe(*core);
            ASSERT_FALSE(core->failed()) << core->failure().what;
        }

        for (const std::int32_t symbol : {kFirstSymbol, kTightFutures}) {
            EXPECT_GT(refused[symbol], 50) << "funds were never short on " << symbol;
            EXPECT_GT(accepted[symbol], 300) << "funds were always short on " << symbol;
        }
        EXPECT_GT(withdrawals_refused, 10) << "no withdrawal was short";

        auto restored = make(true);
        ASSERT_TRUE(restored->recover(7'201));
        ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "after replay"));
        EXPECT_TRUE(restored->validate_internal_state());
    }
}

namespace {

std::filesystem::path last_partition(const std::filesystem::path& folder, std::int64_t base) {
    std::filesystem::path last;
    for (std::int32_t n = 1;; ++n) {
        char suffix[16];
        std::snprintf(suffix, sizeof(suffix), "%04X", static_cast<unsigned>(n));
        const std::filesystem::path path =
            folder / ("exch_" + std::to_string(base) + "_" + suffix + ".journal");
        if (!std::filesystem::exists(path)) {
            return last;
        }
        last = path;
    }
}

std::vector<char> slurp(const std::filesystem::path& path) {
    std::ifstream in{path, std::ios::binary};
    return std::vector<char>{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
}

void spit(const std::filesystem::path& path, const std::vector<char>& bytes) {
    std::ofstream out{path, std::ios::binary | std::ios::trunc};
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

} // namespace

TEST(Persistence, ABookRequestDoesNotLeaveTheLiveCoreWhereReplayCannotFollow) {
    constexpr std::int32_t kFutures = 900;
    constexpr std::int64_t kAlice = kFirstUid;
    constexpr std::int64_t kBob = kFirstUid + 1;
    const CoreSymbolSpecification futures{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 0,
        .maker_fee = 0,
        .margin_buy = 100,
        .margin_sell = 100,
        .symbol_id = kFutures,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::FUTURES_CONTRACT,
    };
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    const auto make = [&storage, &futures] {
        ExchangeCoreConfig config;
        config.risk.margin_trading_enabled = true;
        auto core = std::make_unique<PipelinedExchangeCore>(
            config, PipelineConfig{.ring_buffer_size = 1'024,
                                   .journaling_enabled = true,
                                   .msgs_in_group_limit = 64,
                                   .l2_refresh_interval = std::chrono::hours{1}});
        core->set_storage(storage);
        EXPECT_EQ(core->add_symbol(futures), CommandResultCode::SUCCESS);
        return core;
    };
    const auto order = [](std::int64_t id, std::int64_t uid, OrderAction action, std::int64_t price,
                          std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kFutures;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        return cmd;
    };

    std::vector<OrderCommand> setup;
    std::int64_t transaction = 1;
    for (const auto& [uid, amount] :
         {std::pair{kAlice, std::int64_t{1'500}}, std::pair{kBob, std::int64_t{1'000'000}}}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        setup.push_back(add);
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kUsd;
        deposit.price = amount;
        deposit.order_id = transaction++;
        setup.push_back(deposit);
    }

    Observed before;
    CommandResultCode live_answer = CommandResultCode::NEW;
    {
        auto core = make();
        core->set_results_handler([&live_answer](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.command == OrderCommandType::PLACE_ORDER && cmd.order_id == 40) {
                live_answer = cmd.result_code;
            }
        });
        core->start();
        run(*core, setup);
        ASSERT_EQ(core->snapshot(7'401, 1), CommandResultCode::SUCCESS);

        for (const OrderCommand& cmd : {order(10, kBob, OrderAction::ASK, 1'000, 10),
                                        order(20, kAlice, OrderAction::BID, 1'000, 10),
                                        order(30, kBob, OrderAction::BID, 2'000, 1)}) {
            ASSERT_TRUE(core->await(core->submit_service(cmd)));
        }
        OrderCommand request{};
        request.command = OrderCommandType::ORDER_BOOK_REQUEST;
        request.symbol = kFutures;
        request.size = 5;
        ASSERT_TRUE(core->await(core->submit_service(request)));
        OrderCommand boundary{};
        boundary.command = OrderCommandType::GROUPING_CONTROL;
        boundary.order_id = 1;
        ASSERT_TRUE(core->await(core->submit_service(boundary)));

        ASSERT_TRUE(
            core->await(core->submit_service(order(40, kAlice, OrderAction::BID, 900, 50))));
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }
    EXPECT_EQ(live_answer, CommandResultCode::RISK_NSF)
        << "the live core valued the position at a price only a query had given it";

    auto restored = make();
    ASSERT_TRUE(restored->recover(7'401));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "after replay"));
}

TEST(Persistence, ABlockTornByACrashIsDroppedAndTheNextRunCarriesOn) {
    oeme::test::TempFolder folder{"torn"};
    constexpr std::int64_t kSnapshot = 9'100;

    Observed first_run;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0x7041, 600, 1));
        core->stop();
        first_run = observe(*core);
    }

    const std::filesystem::path torn = last_partition(folder.path(), kSnapshot);
    ASSERT_FALSE(torn.empty());
    std::vector<char> bytes = slurp(torn);
    ASSERT_GT(bytes.size(), 64U);
    const std::size_t whole = bytes.size();
    bytes.insert(bytes.end(), bytes.begin(), bytes.begin() + 40);
    spit(torn, bytes);

    Observed second_run;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 2, 2);
        ASSERT_TRUE(core->recover(kSnapshot)) << "a torn tail must not stop a recovery";
        ASSERT_NO_FATAL_FAILURE(expect_same(first_run, observe(*core), "after the torn tail"));

        core->start();
        run(*core, trading_stream(0x7042, 400, 50'000));
        core->stop();
        second_run = observe(*core);
    }
    ASSERT_EQ(slurp(torn).size(), whole + 40) << "the torn partition was left as it was";

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 2, 2);
    ASSERT_TRUE(core->recover(kSnapshot)) << "the torn tail is now in the middle of the journal";
    ASSERT_NO_FATAL_FAILURE(expect_same(second_run, observe(*core), "after both runs"));
}

class PartsOnly final : public SnapshotStorage {
public:
    explicit PartsOnly(FileSnapshotStorage& under) : under_{under} {}

    [[nodiscard]] bool store(std::int64_t id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        return under_.store(id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return under_.load(id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return under_.exists(id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t id) override { return under_.start_journal(id); }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return under_.append_journal(block);
    }
    [[nodiscard]] bool discard_journal(std::int64_t id) override {
        return under_.discard_journal(id);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t id) override {
        return under_.read_journal(id);
    }
    [[nodiscard]] std::optional<std::vector<std::vector<std::byte>>> read_journal_parts(
        std::int64_t id) override {
        return under_.read_journal_parts(id);
    }

private:
    FileSnapshotStorage& under_;
};

TEST(Persistence, AStoreThatGivesOnlyItsPartsIsReadAPartitionAtATime) {
    oeme::test::TempFolder folder{"parts-only"};
    constexpr std::int64_t kSnapshot = 9'150;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0x7045, 300, 1));
        core->stop();
    }
    const std::filesystem::path torn = last_partition(folder.path(), kSnapshot);
    ASSERT_FALSE(torn.empty());
    std::vector<char> bytes = slurp(torn);
    ASSERT_GT(bytes.size(), 64U);
    bytes.insert(bytes.end(), bytes.begin(), bytes.begin() + 40);
    spit(torn, bytes);

    Observed expected;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        ASSERT_TRUE(core->recover(kSnapshot));
        core->start();
        run(*core, trading_stream(0x7046, 300, 50'000));
        core->stop();
        expected = observe(*core);
    }
    FileSnapshotStorage files{folder.path(), "exch"};
    ASSERT_GE(files.journal_partitions(kSnapshot).size(), 2U);
    PartsOnly storage{files};
    auto core = make_core(storage, 1, 1);
    ASSERT_TRUE(core->recover(kSnapshot)) << "the torn tail was read in the middle of the journal";
    ASSERT_NO_FATAL_FAILURE(expect_same(expected, observe(*core), "read by parts"));
}

TEST(Persistence, DamageInsideTheJournalRefusesTheRecoveryAndTouchesNothing) {
    oeme::test::TempFolder folder{"damaged"};
    constexpr std::int64_t kSnapshot = 9'200;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0x7043, 400, 1));
        run(*core, trading_stream(0x7044, 400, 50'000));
        core->stop();
    }

    const std::filesystem::path first =
        folder.path() / ("exch_" + std::to_string(kSnapshot) + "_0001.journal");
    std::vector<char> bytes = slurp(first);
    ASSERT_GT(bytes.size(), 64U);
    bytes[20] = static_cast<char>(bytes[20] ^ 0x10);
    spit(first, bytes);

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 1, 1);
    EXPECT_FALSE(core->recover(kSnapshot));
    EXPECT_EQ(core->total_profiles(), 0U) << "a refused recovery loaded the snapshot anyway";
}

std::unique_ptr<PipelinedExchangeCore> core_under(SnapshotStorage& storage,
                                                  const ExchangeCoreConfig& rules) {
    auto core =
        std::make_unique<PipelinedExchangeCore>(rules, PipelineConfig{.ring_buffer_size = 1'024,
                                                                      .journaling_enabled = true,
                                                                      .msgs_in_group_limit = 64});
    core->set_storage(storage);
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_EQ(core->add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }
    return core;
}

TEST(Persistence, ASnapshotCarriesTheFingerprintOfTheRulesThatTookIt) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    ExchangeCoreConfig rules;
    rules.matching.self_trade_prevention = SelfTradePrevention::CANCEL_BOTH;
    auto core = core_under(storage, rules);
    core->start();
    run(*core, setup_stream());
    ASSERT_EQ(core->snapshot(9'300, 1), CommandResultCode::SUCCESS);
    core->stop();

    const auto descriptor = PipelinedExchangeCore::read_descriptor(storage, 9'300);
    ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(descriptor->fingerprint, config_fingerprint(rules));
    EXPECT_EQ(core->fingerprint(), config_fingerprint(rules));
    EXPECT_NE(descriptor->fingerprint, config_fingerprint(ExchangeCoreConfig{}));
}

TEST(Persistence, ASnapshotTakenUnderOtherRulesIsRefusedAndLoadsNothing) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    {
        auto core = core_under(storage, ExchangeCoreConfig{});
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(9'301, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xC5, 300, 1));
        core->stop();
    }
    ExchangeCoreConfig other;
    other.matching.self_trade_prevention = SelfTradePrevention::CANCEL_BOTH;

    auto refused = core_under(storage, other);
    EXPECT_FALSE(refused->recover(9'301));
    EXPECT_EQ(refused->total_profiles(), 0U) << "a refused recovery loaded the snapshot anyway";

    auto refused_stopped = core_under(storage, other);
    EXPECT_FALSE(refused_stopped->recover_stopped(storage, 9'301).has_value());
    EXPECT_EQ(refused_stopped->total_profiles(), 0U) << "a refused load loaded the snapshot anyway";

    auto taken = core_under(storage, ExchangeCoreConfig{});
    EXPECT_TRUE(taken->recover(9'301));
    EXPECT_GT(taken->total_profiles(), 0U);
    auto taken_stopped = core_under(storage, ExchangeCoreConfig{});
    EXPECT_TRUE(taken_stopped->recover_stopped(storage, 9'301).has_value());
}

// A frame is a 16-byte header, its length the second big-endian word, then that many bytes.
std::vector<std::size_t> frame_offsets(const std::vector<char>& bytes) {
    std::vector<std::size_t> offsets;
    std::size_t at = 0;
    while (at + 16 <= bytes.size()) {
        offsets.push_back(at);
        std::uint32_t length = 0;
        for (std::size_t i = 4; i < 8; ++i) {
            length = (length << 8) | static_cast<std::uint8_t>(bytes[at + i]);
        }
        at += 16 + length;
    }
    return offsets;
}

TEST(Persistence, AnOperatorMayCutDamageInTheLastPartitionAndRecoverWhatCameBefore) {
    oeme::test::TempFolder folder{"cut"};
    oeme::test::TempFolder clean{"cut-clean"};
    constexpr std::int64_t kSnapshot = 9'300;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 4; ++burst) {
            run(*core, trading_stream(0x7050U + static_cast<std::uint64_t>(burst), 200,
                                      1 + burst * 10'000));
        }
        core->stop();
    }
    const std::string name = "exch_" + std::to_string(kSnapshot) + "_0001.journal";
    std::vector<char> bytes = slurp(folder.path() / name);
    const std::vector<std::size_t> frames = frame_offsets(bytes);
    ASSERT_GE(frames.size(), 3U);
    const std::size_t cut_at = frames[1];

    std::filesystem::copy(folder.path(), clean.path(),
                          std::filesystem::copy_options::recursive
                              | std::filesystem::copy_options::overwrite_existing);
    spit(clean.path() / name,
         std::vector<char>(bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(cut_at)));
    Observed expected;
    {
        FileSnapshotStorage storage{clean.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        ASSERT_TRUE(core->recover(kSnapshot));
        expected = observe(*core);
    }

    bytes[cut_at + 20] = static_cast<char>(bytes[cut_at + 20] ^ 0x10);
    spit(folder.path() / name, bytes);
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        EXPECT_FALSE(core->recover(kSnapshot)) << "refused unless the operator asks";
        EXPECT_EQ(core->total_profiles(), 0U);
    }
    ASSERT_EQ(slurp(folder.path() / name).size(), bytes.size()) << "a refusal cut the journal";
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        ASSERT_TRUE(core->recover(kSnapshot, true, JournalDamage::TRUNCATE_LAST_PARTITION));
        ASSERT_NO_FATAL_FAILURE(expect_same(expected, observe(*core), "cut at the damage"));
    }
    EXPECT_EQ(slurp(folder.path() / name).size(), cut_at) << "the cut is on disk";

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 1, 1);
    ASSERT_TRUE(core->recover(kSnapshot));
    ASSERT_NO_FATAL_FAILURE(expect_same(expected, observe(*core), "after the cut"));
}

TEST(Persistence, DamageBeforeTheLastPartitionIsRefusedEvenWhenTheOperatorWouldCut) {
    oeme::test::TempFolder folder{"cut-early"};
    constexpr std::int64_t kSnapshot = 9'400;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        storage.set_max_journal_file_size(4'096);
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 24; ++burst) {
            run(*core, trading_stream(0x7060U + static_cast<std::uint64_t>(burst), 30,
                                      1 + burst * 10'000));
        }
        core->stop();
    }
    FileSnapshotStorage storage{folder.path(), "exch"};
    ASSERT_GE(storage.journal_partitions(kSnapshot).size(), 2U);
    const std::filesystem::path first =
        folder.path() / ("exch_" + std::to_string(kSnapshot) + "_0001.journal");
    std::vector<char> bytes = slurp(first);
    ASSERT_GE(frame_offsets(bytes).size(), 2U);
    bytes[20] = static_cast<char>(bytes[20] ^ 0x10);
    spit(first, bytes);

    auto core = make_core(storage, 1, 1);
    EXPECT_FALSE(core->recover(kSnapshot, true, JournalDamage::TRUNCATE_LAST_PARTITION));
    EXPECT_EQ(core->total_profiles(), 0U);
    EXPECT_EQ(slurp(first).size(), bytes.size()) << "a partition before the last was cut";
}

TEST(Persistence, TheOperatorsCutIsRefusedWhereTheJournalWentOnInALaterSnapshot) {
    oeme::test::TempFolder folder{"cut-left"};
    constexpr std::int64_t kFirst = 9'500;
    constexpr std::int64_t kSecond = 9'600;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kFirst, 1), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 4; ++burst) {
            run(*core, trading_stream(0x7070U + static_cast<std::uint64_t>(burst), 200,
                                      1 + burst * 10'000));
        }
        ASSERT_EQ(core->snapshot(kSecond, 2), CommandResultCode::SUCCESS);
        for (int burst = 4; burst < 8; ++burst) {
            run(*core, trading_stream(0x7070U + static_cast<std::uint64_t>(burst), 200,
                                      1 + burst * 10'000));
        }
        core->stop();
    }
    Observed expected;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        ASSERT_TRUE(core->recover(kSecond));
        expected = observe(*core);
    }

    const std::filesystem::path first =
        folder.path() / ("exch_" + std::to_string(kFirst) + "_0001.journal");
    const std::vector<char> intact = slurp(first);
    std::vector<char> bytes = intact;
    const std::vector<std::size_t> frames = frame_offsets(bytes);
    ASSERT_GE(frames.size(), 3U);
    bytes[frames[1] + 20] = static_cast<char>(bytes[frames[1] + 20] ^ 0x10);
    spit(first, bytes);
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        EXPECT_FALSE(core->recover(kFirst, true, JournalDamage::TRUNCATE_LAST_PARTITION));
    }
    EXPECT_EQ(slurp(first).size(), bytes.size()) << "a journal the core had left was cut";
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        auto core = make_core(storage, 1, 1);
        ASSERT_TRUE(core->recover(kSecond));
        ASSERT_NO_FATAL_FAILURE(expect_same(expected, observe(*core), "the later journal"));
    }

    spit(first, intact);
    const std::filesystem::path second =
        folder.path() / ("exch_" + std::to_string(kSecond) + "_0001.journal");
    bytes = slurp(second);
    const std::vector<std::size_t> later = frame_offsets(bytes);
    ASSERT_GE(later.size(), 3U);
    bytes[later[1] + 20] = static_cast<char>(bytes[later[1] + 20] ^ 0x10);
    spit(second, bytes);
    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 1, 1);
    EXPECT_TRUE(core->recover(kSecond, true, JournalDamage::TRUNCATE_LAST_PARTITION));
    EXPECT_EQ(slurp(second).size(), later[1]) << "the last journal was not cut";
}

TEST(Persistence, TheOperatorsCutWaitsForTheSnapshotToLoad) {
    oeme::test::TempFolder folder{"cut-load"};
    constexpr std::int64_t kSnapshot = 9'700;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kSnapshot, 1), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 4; ++burst) {
            run(*core, trading_stream(0x7080U + static_cast<std::uint64_t>(burst), 200,
                                      1 + burst * 10'000));
        }
        core->stop();
    }
    const std::filesystem::path journal =
        folder.path() / ("exch_" + std::to_string(kSnapshot) + "_0001.journal");
    std::vector<char> bytes = slurp(journal);
    const std::vector<std::size_t> frames = frame_offsets(bytes);
    ASSERT_GE(frames.size(), 3U);
    bytes[frames[1] + 20] = static_cast<char>(bytes[frames[1] + 20] ^ 0x10);
    spit(journal, bytes);
    const std::filesystem::path part =
        folder.path() / ("exch_" + std::to_string(kSnapshot) + "_ME0.snapshot");
    ASSERT_TRUE(std::filesystem::exists(part));
    std::vector<char> snapshot = slurp(part);
    snapshot[snapshot.size() / 2] = static_cast<char>(snapshot[snapshot.size() / 2] ^ 0x10);
    spit(part, snapshot);

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 1, 1);
    EXPECT_FALSE(core->recover(kSnapshot, true, JournalDamage::TRUNCATE_LAST_PARTITION));
    EXPECT_EQ(slurp(journal).size(), bytes.size()) << "cut for a recovery that was refused";
}

class FailingRiskSnapshot final : public SnapshotStorage {
public:
    explicit FailingRiskSnapshot(std::int64_t failing_id,
                                 SnapshotModule failing_module = SnapshotModule::RISK_ENGINE)
        : failing_id_{failing_id}, failing_module_{failing_module} {}

    MemorySnapshotStorage inner;

    bool store(std::int64_t snapshot_id,
               std::int64_t sequence,
               std::int64_t timestamp,
               SnapshotModule module,
               std::int32_t instance,
               std::span<const std::byte> body) override {
        if (snapshot_id == failing_id_ && module == failing_module_) {
            return false;
        }
        return inner.store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                               SnapshotModule module,
                                               std::int32_t instance) override {
        return inner.load(snapshot_id, module, instance);
    }
    bool exists(std::int64_t snapshot_id, SnapshotModule module, std::int32_t instance) override {
        return inner.exists(snapshot_id, module, instance);
    }
    bool start_journal(std::int64_t snapshot_id) override {
        return inner.start_journal(snapshot_id);
    }
    bool append_journal(std::span<const std::byte> block) override {
        return inner.append_journal(block);
    }
    std::optional<std::vector<std::byte>> read_journal(std::int64_t snapshot_id) override {
        return inner.read_journal(snapshot_id);
    }
    bool discard_journal(std::int64_t snapshot_id) override {
        return inner.discard_journal(snapshot_id);
    }

private:
    std::int64_t failing_id_;
    SnapshotModule failing_module_;
};

TEST_P(Persistence, AFailedSnapshotStillRecoversFromTheOneBefore) {
    const auto [risk_shards, matching_shards] = GetParam();
    FailingRiskSnapshot storage{7'202};
    ASSERT_TRUE(storage.start_journal(0));

    Observed before;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0x5EED, 400, 1));
        ASSERT_EQ(core->snapshot(7'201, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xF00D, 300, 50'000));
        ASSERT_NE(core->snapshot(7'202, 2), CommandResultCode::SUCCESS) << "the disk is full";
        run(*core, trading_stream(0xCAFE, 300, 90'000));
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'201));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "from the last good snapshot"));
}

TEST_P(Persistence, AFailedMatchingHalfStillRecoversFromTheOneBeforeToo) {
    const auto [risk_shards, matching_shards] = GetParam();
    FailingRiskSnapshot storage{7'212, SnapshotModule::MATCHING_ENGINE};
    ASSERT_TRUE(storage.start_journal(0));

    Observed before;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(7'211, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xD00D, 300, 1));
        ASSERT_NE(core->snapshot(7'212, 2), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xBEEF, 300, 60'000));
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'211));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "from the last good snapshot"));
}

TEST_P(Persistence, ARestartWithoutReplayDoesNotResumeTheJournalItSkipped) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(7'301, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0xAAA, 300, 1));
        core->stop();
    }

    Observed second_run;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        ASSERT_TRUE(core->recover(7'301, /*replay_journal=*/false));
        core->start();
        run(*core, trading_stream(0xBBB, 300, 40'000));
        core->stop();
        second_run = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }

    auto restored = make_core(storage, risk_shards, matching_shards);
    ASSERT_TRUE(restored->recover(7'301));
    ASSERT_NO_FATAL_FAILURE(expect_same(second_run, observe(*restored), "after the second run"));
    EXPECT_EQ(storage.discarded_journal_count(), 1U) << "the skipped journal was kept aside";
}

TEST_P(Persistence, ASnapshotTakenWhileOrdersFlowRestoresToTheSameHash) {
    const auto [risk_shards, matching_shards] = GetParam();
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    constexpr std::int64_t kFirst = 7'501;
    constexpr std::int64_t kSecond = 7'502;
    const std::vector<OrderCommand> trading = trading_stream(0xF10E, 8'000, 1);

    Observed before;
    std::int64_t sent_at_first = 0;
    std::int64_t sent_at_second = 0;
    {
        auto core = make_core(storage, risk_shards, matching_shards);
        core->start();
        run(*core, setup_stream());

        std::atomic<std::int64_t> sent{0};
        std::atomic<bool> snapshots_done{false};
        std::atomic<bool> fed{false};
        std::thread feeder{[&] {
            testing::PipelinedFeed feed{*core};
            std::int64_t last = -1;
            for (std::size_t i = 0; i < trading.size(); ++i) {
                if (i == 6'000) {
                    while (!snapshots_done.load()) {
                        std::this_thread::sleep_for(std::chrono::milliseconds{1});
                    }
                }
                last = feed.send(trading[i]);
                sent.store(static_cast<std::int64_t>(i + 1));
            }
            fed.store(core->await(last));
        }};
        const auto wait_for_sent = [&sent](std::int64_t count) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{60};
            while (sent.load() < count && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
        };
        wait_for_sent(1'500);
        const CommandResultCode first = core->snapshot(kFirst, 1);
        sent_at_first = sent.load();
        wait_for_sent(4'000);
        const CommandResultCode second = core->snapshot(kSecond, 2);
        sent_at_second = sent.load();
        snapshots_done.store(true);
        feeder.join();

        EXPECT_EQ(first, CommandResultCode::SUCCESS);
        EXPECT_EQ(second, CommandResultCode::SUCCESS);
        EXPECT_TRUE(fed.load());
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }
    EXPECT_LT(sent_at_second, static_cast<std::int64_t>(trading.size()))
        << "the orders had all been sent before the snapshots: nothing flowed beside them";
    EXPECT_GT(sent_at_first, 0);

    for (const std::int64_t id : {kFirst, kSecond}) {
        auto restored = make_core(storage, risk_shards, matching_shards);
        ASSERT_TRUE(restored->recover(id)) << id;
        ASSERT_NO_FATAL_FAILURE(
            expect_same(before, observe(*restored), "from " + std::to_string(id)));
        EXPECT_TRUE(restored->validate_internal_state()) << id;
    }
}

class SlowSnapshotStore final : public SnapshotStorage {
public:
    explicit SlowSnapshotStore(std::chrono::milliseconds pause) : pause_{pause} {}

    MemorySnapshotStorage inner;
    std::atomic<std::int64_t> slow_id{-1};
    std::atomic<int> begun{0};

    bool store(std::int64_t snapshot_id,
               std::int64_t sequence,
               std::int64_t timestamp,
               SnapshotModule module,
               std::int32_t instance,
               std::span<const std::byte> body) override {
        if (snapshot_id == slow_id.load()) {
            begun.fetch_add(1);
            std::this_thread::sleep_for(pause_);
        }
        return inner.store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                               SnapshotModule module,
                                               std::int32_t instance) override {
        return inner.load(snapshot_id, module, instance);
    }
    bool exists(std::int64_t snapshot_id, SnapshotModule module, std::int32_t instance) override {
        return inner.exists(snapshot_id, module, instance);
    }
    bool start_journal(std::int64_t snapshot_id) override {
        return inner.start_journal(snapshot_id);
    }
    bool append_journal(std::span<const std::byte> block) override {
        return inner.append_journal(block);
    }
    std::optional<std::vector<std::byte>> read_journal(std::int64_t snapshot_id) override {
        return inner.read_journal(snapshot_id);
    }
    bool discard_journal(std::int64_t snapshot_id) override {
        return inner.discard_journal(snapshot_id);
    }

private:
    std::chrono::milliseconds pause_;
};

TEST(Persistence, TheAnswersDoNotWaitForTheStore) {
    // 300 ms a part, 1.5 s in all: commands sent meanwhile are answered before it returns.
    constexpr std::chrono::milliseconds kPerPart{300};
    constexpr std::int64_t kSnapshot = 7'601;
    SlowSnapshotStore storage{kPerPart};
    ASSERT_TRUE(storage.start_journal(0));
    auto core = make_core(storage, 1, 1);
    core->start();
    run(*core, setup_stream());
    run(*core, trading_stream(0x5701, 600, 1));

    storage.slow_id.store(kSnapshot);
    std::atomic<bool> returned{false};
    CommandResultCode result = CommandResultCode::NEW;
    std::thread snapshotter{[&] {
        result = core->snapshot(kSnapshot, 1);
        returned.store(true);
    }};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{60};
    while (storage.begun.load() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    const bool store_begun = storage.begun.load() > 0;
    run(*core, trading_stream(0x5702, 200, 50'000));
    const bool answered_first = !returned.load();
    snapshotter.join();

    EXPECT_TRUE(store_begun) << "the store never began";
    EXPECT_TRUE(answered_first) << "the commands waited for the snapshot's store";
    EXPECT_EQ(result, CommandResultCode::SUCCESS) << "SUCCESS still means whole on the store";
    const PipelinedExchangeCore::SnapshotStats stats = core->snapshot_stats();
    EXPECT_EQ(stats.last_id, kSnapshot);
    const auto nanos = [](std::chrono::milliseconds ms) {
        return static_cast<std::uint64_t>(std::chrono::nanoseconds{ms}.count());
    };
    EXPECT_GE(stats.last_write_nanos, nanos(5 * kPerPart)) << "every part's store is counted";
    // Generous, for a loaded host: a pause that waited for even one part's store would reach it.
    EXPECT_LT(stats.last_pause_nanos, nanos(kPerPart));
    EXPECT_LE(stats.last_capture_nanos, stats.last_pause_nanos) << "a capture is inside the pause";
    EXPECT_GE(stats.last_nanos, stats.last_write_nanos) << "the whole snapshot, its store included";
    core->stop();
    const Observed before = observe(*core);
    ASSERT_FALSE(core->failed()) << core->failure().what;

    auto restored = make_core(storage, 1, 1);
    ASSERT_TRUE(restored->recover(kSnapshot));
    ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), "from the slow snapshot"));
}

TEST(Persistence, AFailureMidWriteLeavesNoWholeSnapshotAndRecoversFromTheOneBefore) {
    constexpr std::int64_t kBefore = 7'701;
    constexpr std::int64_t kFailing = 7'702;
    for (const SnapshotModule refused :
         {SnapshotModule::RISK_ENGINE, SnapshotModule::MATCHING_ENGINE,
          SnapshotModule::DESCRIPTOR}) {
        const std::string what = "refused " + std::to_string(static_cast<int>(refused));
        FailingRiskSnapshot storage{kFailing, refused};
        ASSERT_TRUE(storage.start_journal(0));

        Observed before;
        {
            auto core = make_core(storage, 2, 2);
            core->start();
            run(*core, setup_stream());
            run(*core, trading_stream(0x7701, 300, 1));
            ASSERT_EQ(core->snapshot(kBefore, 1), CommandResultCode::SUCCESS) << what;
            run(*core, trading_stream(0x7702, 300, 50'000));
            const CommandResultCode code = core->snapshot(kFailing, 2);
            EXPECT_NE(code, CommandResultCode::SUCCESS) << what;
            if (refused == SnapshotModule::MATCHING_ENGINE) {
                EXPECT_EQ(code, CommandResultCode::STATE_PERSIST_MATCHING_ENGINE_FAILED) << what;
            } else if (refused == SnapshotModule::RISK_ENGINE) {
                EXPECT_EQ(code, CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED) << what;
            }
            const PipelinedExchangeCore::SnapshotStats stats = core->snapshot_stats();
            EXPECT_EQ(stats.failed, 1U) << what;
            EXPECT_EQ(stats.last_id, kBefore) << what << ": the last whole one";
            run(*core, trading_stream(0x7703, 300, 90'000));
            core->stop();
            before = observe(*core);
            ASSERT_FALSE(core->failed()) << what << ": " << core->failure().what;
        }
        EXPECT_FALSE(storage.inner.exists(kFailing, SnapshotModule::DESCRIPTOR, 0))
            << what << ": a snapshot the store refused part of was made whole";

        auto from_failed = make_core(storage, 2, 2);
        EXPECT_FALSE(from_failed->recover(kFailing)) << what;

        auto restored = make_core(storage, 2, 2);
        ASSERT_TRUE(restored->recover(kBefore)) << what;
        ASSERT_NO_FATAL_FAILURE(expect_same(before, observe(*restored), what));
    }
}

TEST(Persistence, ACrashBeforeThePartsAreStoredLosesNoCommand) {
    constexpr std::int64_t kBefore = 7'801;
    constexpr std::int64_t kLost = 7'802;
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));

    Observed before;
    {
        auto core = make_core(storage, 2, 2);
        core->start();
        run(*core, setup_stream());
        run(*core, trading_stream(0x7801, 300, 1));
        ASSERT_EQ(core->snapshot(kBefore, 1), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0x7802, 300, 50'000));
        ASSERT_EQ(core->snapshot(kLost, 2), CommandResultCode::SUCCESS);
        run(*core, trading_stream(0x7803, 400, 90'000));
        core->stop();
        before = observe(*core);
        ASSERT_FALSE(core->failed()) << core->failure().what;
    }
    ASSERT_TRUE(storage.read_journal(kLost).has_value()) << "nothing was journaled in its base";
    ASSERT_TRUE(storage.drop_snapshot(kLost));
    ASSERT_FALSE(storage.exists(kLost, SnapshotModule::RISK_ENGINE, 0));
    ASSERT_FALSE(storage.exists(kLost, SnapshotModule::DESCRIPTOR, 0));

    auto lost = make_core(storage, 2, 2);
    EXPECT_FALSE(lost->recover(kLost));

    auto restored = make_core(storage, 2, 2);
    ASSERT_TRUE(restored->recover(kBefore))
        << "the recovery did not follow the journal into the base of a snapshot not stored";
    ASSERT_NO_FATAL_FAILURE(
        expect_same(before, observe(*restored), "through the base of the lost snapshot"));
    EXPECT_TRUE(restored->validate_internal_state());
}

TEST(Persistence, ASnapshotIdTheStoreHoldsIsRefusedBeforeThePairIsPublished) {
    constexpr std::int64_t kBefore = 7'901;
    constexpr std::int64_t kHeld = 7'902;
    constexpr std::int64_t kNext = 7'903;
    struct Held {
        std::string what;
        std::optional<SnapshotModule> module;
        std::int32_t instance = 0;
    };
    const std::vector<Held> held_cases{
        {.what = "a journal in its base", .module = std::nullopt},
        {.what = "a matching shard's part", .module = SnapshotModule::MATCHING_ENGINE},
        {.what = "a risk shard's part", .module = SnapshotModule::RISK_ENGINE},
        {.what = "a descriptor", .module = SnapshotModule::DESCRIPTOR},
        {.what = "the session sequences", .module = SnapshotModule::SESSIONS, .instance = 0},
        {.what = "the session outcomes", .module = SnapshotModule::SESSIONS, .instance = 1},
    };
    for (const Held& held : held_cases) {
        const bool in_journal = !held.module.has_value();
        const std::string& what = held.what;
        MemorySnapshotStorage storage;
        const std::vector<std::byte> stray(16, std::byte{0x77});
        if (in_journal) {
            ASSERT_TRUE(storage.start_journal(kHeld));
            ASSERT_TRUE(storage.append_journal(stray));
        } else {
            ASSERT_TRUE(storage.store(kHeld, 1, 1, *held.module, held.instance, stray));
        }
        ASSERT_TRUE(storage.start_journal(0));

        Observed before;
        {
            auto core = make_core(storage, 1, 1);
            core->start();
            run(*core, setup_stream());
            ASSERT_EQ(core->snapshot(kBefore, 1), CommandResultCode::SUCCESS) << what;
            run(*core, trading_stream(0x7901, 300, 1));

            EXPECT_NE(core->snapshot(kHeld, 2), CommandResultCode::SUCCESS) << what;
            EXPECT_EQ(core->snapshot_stats().failed, 1U) << what;
            run(*core, trading_stream(0x7902, 300, 50'000));
            EXPECT_EQ(storage.journal_base_now(), std::optional<std::int64_t>{kBefore})
                << what << ": the journal moved for a refused id";
            std::size_t parts_held = 0;
            for (const MemorySnapshotStorage::LogEntry& entry : storage.log()) {
                parts_held += entry.snapshot_id == kHeld ? 1U : 0U;
            }
            EXPECT_EQ(parts_held, in_journal ? 0U : 1U)
                << what << ": a part was stored for a refused id";

            ASSERT_EQ(core->snapshot(kNext, 3), CommandResultCode::SUCCESS) << what;
            run(*core, trading_stream(0x7903, 200, 90'000));
            core->stop();
            before = observe(*core);
            ASSERT_FALSE(core->failed()) << what << ": " << core->failure().what;
        }
        if (in_journal) {
            EXPECT_EQ(storage.read_journal(kHeld), stray) << "the journal it held is untouched";
        } else {
            EXPECT_EQ(storage.load(kHeld, *held.module, held.instance), stray)
                << what << ": the part it held is untouched";
        }
        for (const std::int64_t id : {kBefore, kNext}) {
            auto restored = make_core(storage, 1, 1);
            ASSERT_TRUE(restored->recover(id)) << what << " " << id;
            ASSERT_NO_FATAL_FAILURE(
                expect_same(before, observe(*restored), what + " from " + std::to_string(id)));
        }
    }
}

TEST(Persistence, ACutFindsAnOrphanAmongJournalBasesToo) {
    oeme::test::TempFolder folder{"cut-orphan"};
    constexpr std::int64_t kFirst = 9'800;
    constexpr std::int64_t kSecond = 9'900;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        ASSERT_EQ(core->snapshot(kFirst, 1), CommandResultCode::SUCCESS);
        for (int burst = 0; burst < 4; ++burst) {
            run(*core, trading_stream(0x7090U + static_cast<std::uint64_t>(burst), 200,
                                      1 + burst * 10'000));
        }
        ASSERT_EQ(core->snapshot(kSecond, 2), CommandResultCode::SUCCESS);
        for (int burst = 4; burst < 6; ++burst) {
            run(*core, trading_stream(0x7090U + static_cast<std::uint64_t>(burst), 200,
                                      1 + burst * 10'000));
        }
        core->stop();
    }
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.drop_snapshot(kSecond));
        ASSERT_TRUE(storage.snapshot_ids(SnapshotModule::RISK_ENGINE, 0)
                    == std::vector<std::int64_t>{kFirst})
            << "the later snapshot's parts are gone";
        ASSERT_FALSE(storage.journal_partitions(kSecond).empty()) << "its journal stays";
    }

    const std::filesystem::path first =
        folder.path() / ("exch_" + std::to_string(kFirst) + "_0001.journal");
    std::vector<char> bytes = slurp(first);
    const std::vector<std::size_t> frames = frame_offsets(bytes);
    ASSERT_GE(frames.size(), 3U);
    bytes[frames[1] + 20] = static_cast<char>(bytes[frames[1] + 20] ^ 0x10);
    spit(first, bytes);

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 1, 1);
    EXPECT_FALSE(core->recover(kFirst, true, JournalDamage::TRUNCATE_LAST_PARTITION))
        << "the cut would orphan the journal of a base with no part left";
    EXPECT_EQ(core->total_profiles(), 0U);
    EXPECT_EQ(slurp(first).size(), bytes.size()) << "a journal the core had left was cut";
}

TEST(Persistence, ACutInTheLastBaseFollowsTheEarlierJournalsThroughABaseWithNoPartLeft) {
    oeme::test::TempFolder folder{"cut-through-lost"};
    constexpr std::int64_t kFirst = 9'810;
    constexpr std::int64_t kLost = 9'820;
    constexpr std::int64_t kLast = 9'830;
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.start_journal(0));
        auto core = make_core(storage, 1, 1);
        core->start();
        run(*core, setup_stream());
        int burst = 0;
        for (const std::int64_t id : {kFirst, kLost, kLast}) {
            ASSERT_EQ(core->snapshot(id, burst + 1), CommandResultCode::SUCCESS) << id;
            for (const int end = burst + 4; burst < end; ++burst) {
                run(*core, trading_stream(0x70A0U + static_cast<std::uint64_t>(burst), 200,
                                          1 + burst * 10'000));
            }
        }
        core->stop();
    }
    {
        FileSnapshotStorage storage{folder.path(), "exch"};
        ASSERT_TRUE(storage.drop_snapshot(kLost));
        ASSERT_FALSE(storage.exists(kLost, SnapshotModule::RISK_ENGINE, 0));
        ASSERT_FALSE(storage.journal_partitions(kLost).empty()) << "its journal stays";
    }

    const std::filesystem::path last =
        folder.path() / ("exch_" + std::to_string(kLast) + "_0001.journal");
    std::vector<char> bytes = slurp(last);
    const std::vector<std::size_t> frames = frame_offsets(bytes);
    ASSERT_GE(frames.size(), 3U);
    bytes[frames[1] + 20] = static_cast<char>(bytes[frames[1] + 20] ^ 0x10);
    spit(last, bytes);

    FileSnapshotStorage storage{folder.path(), "exch"};
    auto core = make_core(storage, 1, 1);
    EXPECT_TRUE(core->recover(kLast, true, JournalDamage::TRUNCATE_LAST_PARTITION))
        << "the journal before the lost snapshot's base was taken for an orphan";
    EXPECT_EQ(slurp(last).size(), frames[1]) << "the last journal was not cut";
}

TEST(Persistence, ASnapshotAskedOfAStoppedCoreIsRefusedAndNothingRunsAtTheNextStart) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    auto core = make_core(storage, 1, 1);
    std::atomic<int> persists{0};
    core->set_results_handler([&persists](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::PERSIST_STATE_MATCHING
            || cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
            persists.fetch_add(1);
        }
    });

    EXPECT_EQ(core->snapshot(5, 1'700'000'000'000),
              CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED)
        << "before the start";
    EXPECT_EQ(core->snapshot_stats().failed, 1U);
    EXPECT_EQ(core->snapshot_stats().taken, 0U);

    core->start();
    run(*core, setup_stream());
    ASSERT_EQ(core->snapshot(7, 1'700'000'001'000), CommandResultCode::SUCCESS);
    run(*core, trading_stream(0x5701, 50, 1));
    core->stop();
    ASSERT_FALSE(core->failed()) << core->failure().what;
    EXPECT_EQ(persists.load(), 2) << "the running core's pair, and no other";
    EXPECT_FALSE(storage.exists(5, SnapshotModule::DESCRIPTOR, 0));
    EXPECT_TRUE(storage.exists(7, SnapshotModule::DESCRIPTOR, 0));

    EXPECT_EQ(core->snapshot(8, 1'700'000'002'000),
              CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED)
        << "after the stop";
    EXPECT_FALSE(storage.exists(8, SnapshotModule::DESCRIPTOR, 0));
    EXPECT_EQ(core->snapshot_stats().failed, 2U);
    EXPECT_EQ(core->snapshot_stats().taken, 1U);
}

class UndroppableStore final : public SnapshotStorage {
public:
    MemorySnapshotStorage inner;
    int drops = 0;

    bool store(std::int64_t snapshot_id,
               std::int64_t sequence,
               std::int64_t timestamp,
               SnapshotModule module,
               std::int32_t instance,
               std::span<const std::byte> body) override {
        return inner.store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                               SnapshotModule module,
                                               std::int32_t instance) override {
        return inner.load(snapshot_id, module, instance);
    }
    bool exists(std::int64_t snapshot_id, SnapshotModule module, std::int32_t instance) override {
        return inner.exists(snapshot_id, module, instance);
    }
    bool start_journal(std::int64_t snapshot_id) override {
        return inner.start_journal(snapshot_id);
    }
    bool append_journal(std::span<const std::byte> block) override {
        return inner.append_journal(block);
    }
    std::optional<std::vector<std::byte>> read_journal(std::int64_t snapshot_id) override {
        return inner.read_journal(snapshot_id);
    }
    bool discard_journal(std::int64_t snapshot_id) override {
        return inner.discard_journal(snapshot_id);
    }
    bool drop_snapshot(std::int64_t) override {
        ++drops;
        return false;
    }
};

TEST(Persistence, ANewRunDoesNotBeginOverASnapshotZeroItsStoreCannotDrop) {
    MemorySnapshotStorage journal;
    auto core = make_core(journal, 1, 1);
    UndroppableStore next;
    EXPECT_FALSE(core->begin_run(next, 1'700'000'000'000));
    EXPECT_EQ(next.drops, 1);
    EXPECT_EQ(next.inner.snapshot_count(), 0U) << "a part written over what could not be dropped";

    MemorySnapshotStorage fresh;
    EXPECT_TRUE(core->begin_run(fresh, 1'700'000'000'000)) << "a store that drops it";
    EXPECT_TRUE(fresh.exists(0, SnapshotModule::DESCRIPTOR, 0));
}

} // namespace
} // namespace oeme::core
