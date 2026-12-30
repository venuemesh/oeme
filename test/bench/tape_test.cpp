// SPDX-License-Identifier: Apache-2.0

#include "tape.hpp"

#include "oeme/core/book/order_book_naive.hpp"
#include "oeme/core/engine/exchange_core.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace oeme::bench::tape {
namespace {

using core::CommandResultCode;
using core::OrderCommandType;

TapeSpec small_spec(std::int64_t commands) {
    TapeSpec spec;
    spec.workload.venue = true;
    spec.workload.symbol_count = 6;
    spec.workload.users = 2'000;
    spec.workload.venue_hot_resting = 400;
    spec.workload.venue_tail_resting = 40;
    spec.workload.funding_scale = 1'000;
    spec.commands = commands;
    spec.seed = 11;
    return spec;
}

std::filesystem::path scratch_dir(const std::string& name) {
    const std::filesystem::path dir =
        std::filesystem::temp_directory_path() / ("oeme-tape-" + name);
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);
    return dir;
}

TEST(TapeCycle, ClosesOnItsStandingBookAtAnyLength) {
    const TapeSpec spec = small_spec(1'000'000);
    const StandingBooks standing{spec};
    for (const std::int64_t length : {1, 2, 5, 40, 1'000, 30'000}) {
        for (const std::size_t symbol : {std::size_t{0}, std::size_t{5}}) {
            CycleGenerator cycle{spec, symbol, length, standing.of(symbol)};
            for (std::int64_t i = 0; i < length; ++i) {
                static_cast<void>(cycle.next(i, false));
            }
            EXPECT_EQ(cycle.done(), length);
            EXPECT_TRUE(cycle.at_standing()) << "symbol " << symbol << ", length " << length;
            EXPECT_EQ(cycle.restore_needs(), 0);
        }
    }
}

TEST(TapeCycle, TradesAndRestoresInALongOne) {
    const TapeSpec spec = small_spec(1'000'000);
    const StandingBooks standing{spec};
    CycleGenerator cycle{spec, 0, 200'000, standing.of(0)};
    std::int64_t farthest = 0;
    for (std::int64_t i = 0; i < 200'000; ++i) {
        static_cast<void>(cycle.next(i, false));
        farthest = std::max(farthest, std::abs(cycle.mid() - cycle.start_mid()));
    }
    EXPECT_TRUE(cycle.at_standing());
    EXPECT_GT(cycle.counts().trades, 1'000);
    EXPECT_GT(cycle.counts().restore, 0);
    EXPECT_LE(cycle.counts().spare, restore_step(spec.workload));
    EXPECT_LT(farthest, standing.levels(0));
}

TEST(TapeCycle, LeavesItsRestoreRoomWhateverOneCommandTakes) {
    TapeSpec spec = small_spec(1'000'000);
    spec.workload.venue_sweep_levels = 6;
    spec.workload.venue_aggressive_share = 0.5;
    const StandingBooks standing{spec};
    for (std::int64_t length = 50; length < 6'000; length += 37) {
        for (const std::size_t symbol : {std::size_t{0}, std::size_t{3}}) {
            CycleGenerator cycle{spec, symbol, length, standing.of(symbol)};
            for (std::int64_t i = 0; i < length; ++i) {
                ASSERT_NO_THROW(static_cast<void>(cycle.next(i, false)))
                    << "symbol " << symbol << ", length " << length << ", command " << i;
            }
            ASSERT_TRUE(cycle.at_standing()) << "symbol " << symbol << ", length " << length;
        }
    }
}

TEST(TapeCycle, ItsTakersLeanBackTowardsTheStart) {
    TapeSpec spec = small_spec(1'000'000);
    spec.workload.venue_sweep_levels = 6;
    const StandingBooks standing{spec};
    CycleGenerator cycle{spec, 0, 400'000, standing.of(0)};
    std::array<std::array<double, 2>, 2> takers{};
    for (std::int64_t i = 0; i < 400'000; ++i) {
        const std::int64_t from_start = cycle.mid() - cycle.start_mid();
        const OrderCommand cmd = cycle.next(i, false);
        if (from_start != 0 && cmd.command == OrderCommandType::PLACE_ORDER
            && cmd.order_type == core::OrderType::IOC) {
            ++takers[from_start > 0 ? 1 : 0][cmd.action == core::OrderAction::BID ? 1 : 0];
        }
    }
    ASSERT_GT(takers[1][0] + takers[1][1], 1'000.0);
    ASSERT_GT(takers[0][0] + takers[0][1], 1'000.0);
    const double buys_above = takers[1][1] / (takers[1][0] + takers[1][1]);
    const double buys_below = takers[0][1] / (takers[0][0] + takers[0][1]);
    EXPECT_LT(buys_above + 0.2, buys_below) << buys_above << " above, " << buys_below << " below";
}

TEST(TapeCycle, IsWhatTheReferenceBookDoes) {
    const TapeSpec spec = small_spec(1'000'000);
    const StandingBooks standing{spec};
    CycleGenerator cycle{spec, 1, 50'000, standing.of(1)};
    core::MatcherEventPool pool{4'096};
    core::OrderBookNaive book{symbol_at(spec.workload, 1), pool};
    const auto run = [&](OrderCommand cmd) {
        if (cmd.command == OrderCommandType::PLACE_ORDER
            || cmd.command == OrderCommandType::INCREASE_ORDER) {
            cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        const CommandResultCode code = cmd.command == OrderCommandType::INCREASE_ORDER
                                           ? book.increase_order(cmd)
                                           : book.process(cmd);
        pool.release_chain(cmd.matcher_event);
        return code;
    };
    for (const OrderCommand& cmd : standing.placements(spec)) {
        if (cmd.symbol == spec.workload.symbol_id + 1) {
            ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
        }
    }
    for (std::int64_t i = 0; i < 50'000; ++i) {
        ASSERT_EQ(run(cycle.next(i, false)), CommandResultCode::SUCCESS) << "command " << i;
    }
    ASSERT_EQ(book.order_count(), standing.of(1).size());
    for (const StandingOrder& order : standing.of(1)) {
        const auto now = book.find_order(order.id);
        ASSERT_TRUE(now.has_value());
        EXPECT_EQ(now->remaining(), order.size);
        EXPECT_EQ(now->price, order.price);
    }
}

TEST(TapeSchedule, DrawsAlikeInAnyPieceAndByTheLaw) {
    const TapeSpec spec = small_spec(1'000'000);
    const Schedule schedule{spec};
    std::vector<std::uint32_t> whole(4 * Schedule::kBlock);
    schedule.draw(0, whole);
    std::vector<std::uint32_t> piece(Schedule::kBlock + 7);
    schedule.draw(2 * Schedule::kBlock, piece);
    EXPECT_TRUE(std::equal(piece.begin(), piece.end(), whole.begin() + 2 * Schedule::kBlock));
    std::vector<std::uint32_t> inside(Schedule::kBlock);
    schedule.draw(Schedule::kBlock + 2'048 * 31, inside);
    EXPECT_TRUE(
        std::equal(inside.begin(), inside.end(), whole.begin() + Schedule::kBlock + 2'048 * 31));
    const Schedule kept{spec.seed,
                        {schedule.thresholds().begin(), schedule.thresholds().end()},
                        {schedule.aliases().begin(), schedule.aliases().end()}};
    std::vector<std::uint32_t> again(whole.size());
    kept.draw(0, again);
    EXPECT_EQ(again, whole);
    std::vector<std::int64_t> seen(schedule.symbols(), 0);
    for (const std::uint32_t s : whole) {
        ++seen[s];
    }
    for (std::size_t s = 0; s < schedule.symbols(); ++s) {
        const double expected = schedule.share(s) * static_cast<double>(whole.size());
        EXPECT_NEAR(static_cast<double>(seen[s]), expected, 5.0 * std::sqrt(expected))
            << "symbol " << s;
    }
}

FrameCodec test_codec() {
    return FrameCodec{.lap = 1'000'000,
                      .first_lap_id = kFirstLapId,
                      .first_uid = 100,
                      .base_price = 10'000,
                      .reserve_offset = 50,
                      .first_symbol = 7};
}

OrderCommand command(OrderCommandType type,
                     std::int32_t symbol,
                     std::int64_t uid,
                     std::int64_t id) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.symbol = symbol;
    cmd.uid = uid;
    cmd.order_id = id;
    return cmd;
}

TEST(TapeCodec, ReadsBackEveryKindOfCommandItHolds) {
    const FrameCodec codec = test_codec();
    const std::int64_t first = 5'000;
    const std::int64_t base = codec.first_lap_id + codec.lap + first;
    std::vector<OrderCommand> in;
    OrderCommand gtc = command(OrderCommandType::PLACE_ORDER, 7, 100, base + 0);
    gtc.action = core::OrderAction::BID;
    gtc.price = 9'990;
    gtc.size = 3;
    gtc.reserve_bid_price = 9'990 + 50;
    in.push_back(gtc);
    OrderCommand ioc = command(OrderCommandType::PLACE_ORDER, 8, 2'000'000, base + 1);
    ioc.order_type = core::OrderType::IOC;
    ioc.price = 10'020;
    ioc.size = 400;
    in.push_back(ioc);
    OrderCommand odd = ioc;
    odd.order_id = base + 2;
    odd.action = core::OrderAction::BID;
    odd.price = 3;
    odd.reserve_bid_price = 17;
    in.push_back(odd);
    in.push_back(command(OrderCommandType::CANCEL_ORDER, 7, 101, base + 0));
    in.push_back(command(OrderCommandType::CANCEL_ORDER, 9, 102, kFirstLapId + 900'000));
    OrderCommand move = command(OrderCommandType::MOVE_ORDER, 8, 103, base + 1);
    move.price = 10'001;
    in.push_back(move);
    OrderCommand standing = command(OrderCommandType::PLACE_ORDER, 7, 104, 12);
    standing.action = core::OrderAction::BID;
    standing.price = 9'999;
    standing.size = 2;
    standing.reserve_bid_price = 9'999 + 50;
    in.push_back(standing);
    OrderCommand increase = command(OrderCommandType::INCREASE_ORDER, 9, 105, 13);
    increase.price = 10'001;
    increase.size = 1;
    in.push_back(increase);
    const std::vector<std::uint32_t> symbols{0, 1, 1, 0, 2, 1, 0, 2};
    std::vector<std::byte> bytes;
    encode_commands(codec, in, first, symbols, bytes);
    EXPECT_LT(bytes.size(), 8 * in.size());
    std::vector<OrderCommand> out(in.size());
    ASSERT_TRUE(decode_commands(codec, bytes, first, symbols, out));
    for (std::size_t i = 0; i < in.size(); ++i) {
        const OrderCommand& a = in[i];
        const OrderCommand& b = out[i];
        EXPECT_EQ(a.command, b.command) << i;
        EXPECT_EQ(a.symbol, b.symbol) << i;
        EXPECT_EQ(a.uid, b.uid) << i;
        EXPECT_EQ(a.order_id, b.order_id) << i;
        EXPECT_EQ(a.price, b.price) << i;
        EXPECT_EQ(a.size, b.size) << i;
        EXPECT_EQ(a.reserve_bid_price, b.reserve_bid_price) << i;
        EXPECT_EQ(a.action, b.action) << i;
        EXPECT_EQ(a.order_type, b.order_type) << i;
    }
    std::vector<OrderCommand> fewer(in.size() - 1);
    EXPECT_FALSE(decode_commands(codec, bytes, first, symbols, fewer));
    bytes.pop_back();
    EXPECT_FALSE(decode_commands(codec, bytes, first, symbols, out));
}

TEST(TapeCodec, RefusesWhatItWouldLose) {
    const FrameCodec codec = test_codec();
    const std::int64_t first = 5'000;
    const std::int64_t id = codec.first_lap_id + codec.lap + first;
    const std::vector<std::uint32_t> symbols{0};
    const auto refused = [&](const OrderCommand& cmd) {
        std::vector<std::byte> bytes;
        try {
            encode_commands(codec, std::span{&cmd, 1}, first, symbols, bytes);
        } catch (const std::logic_error&) {
            return true;
        }
        return false;
    };
    OrderCommand good = command(OrderCommandType::PLACE_ORDER, 7, 100, id);
    good.price = 10'000;
    good.size = 1;
    EXPECT_FALSE(refused(good));
    OrderCommand other = good;
    other.symbol = 8;
    EXPECT_TRUE(refused(other));
    other = good;
    other.order_id = id + 1;
    EXPECT_TRUE(refused(other));
    other = good;
    other.order_type = core::OrderType::FOK;
    EXPECT_TRUE(refused(other));
    other = good;
    other.timestamp = 1;
    EXPECT_TRUE(refused(other));
    other = good;
    other.uid = 99;
    EXPECT_TRUE(refused(other));
    OrderCommand ahead = command(OrderCommandType::CANCEL_ORDER, 7, 100, id);
    EXPECT_TRUE(refused(ahead));
    OrderCommand priced = command(OrderCommandType::CANCEL_ORDER, 7, 100, id - 1);
    EXPECT_FALSE(refused(priced));
    priced.price = 5;
    EXPECT_TRUE(refused(priced));
    EXPECT_TRUE(refused(command(OrderCommandType::REDUCE_ORDER, 7, 100, id - 1)));
}

std::vector<std::map<std::pair<int, int>, std::int64_t>> play(const TapeSpec& spec,
                                                              const TapeFile& tape,
                                                              int laps) {
    WorkloadConfig workload = spec.workload;
    core::ExchangeCore core{core_config_for(workload)};
    for (const auto& symbol : symbols_of(workload)) {
        EXPECT_EQ(core.add_symbol(symbol), CommandResultCode::SUCCESS);
    }
    std::map<std::pair<int, int>, std::int64_t>* counting = nullptr;
    core.set_results_handler([&](const OrderCommand& cmd, const core::EventPoolView&) {
        if (counting != nullptr) {
            ++(*counting)[{static_cast<int>(cmd.command), core::to_code(cmd.result_code)}];
        }
    });
    for (const OrderCommand& cmd : accounts(workload)) {
        core.publish_service(cmd);
    }
    for (const OrderCommand& cmd : tape.standing()) {
        core.publish_client(cmd);
    }
    core.drain();
    std::vector<std::map<std::pair<int, int>, std::int64_t>> answers(static_cast<std::size_t>(laps)
                                                                     + 1);
    std::vector<OrderCommand> out(kFrameCommands);
    FrameScratch scratch;
    for (int lap = 0; lap <= laps; ++lap) {
        counting = &answers[static_cast<std::size_t>(lap)];
        for (std::size_t frame = 0; frame < tape.frames(); ++frame) {
            const std::int64_t count = decode_frame(tape, frame, lap, out, scratch);
            EXPECT_GE(count, 0);
            for (std::int64_t i = 0; i < count; ++i) {
                core.publish_client(out[static_cast<std::size_t>(i)]);
            }
            core.drain();
        }
    }
    return answers;
}

TEST(TapeFile, EveryLapGetsTheSameAnswersAndAllAreAccepted) {
    const TapeSpec spec = small_spec(150'000);
    const std::filesystem::path dir = scratch_dir("laps");
    const std::string path = (dir / file_name(spec)).string();
    const WriteResult written = write_tape(spec, path, 3);
    ASSERT_TRUE(written.ok) << written.error;
    std::string error;
    const auto tape = TapeFile::open(path, true, error);
    ASSERT_NE(tape, nullptr) << error;
    EXPECT_EQ(tape->header().commands, 150'000);
    EXPECT_EQ(tape->standing().size(), StandingBooks{spec}.total());

    const auto answers = play(spec, *tape, 3);
    std::int64_t lap_one = 0;
    for (const auto& [key, count] : answers[1]) {
        EXPECT_EQ(key.second, core::to_code(CommandResultCode::SUCCESS))
            << "command " << key.first << " answered " << key.second << " " << count << " times";
        lap_one += count;
    }
    EXPECT_EQ(lap_one, 150'000);
    EXPECT_EQ(answers[2], answers[1]);
    EXPECT_EQ(answers[3], answers[1]);
    for (const auto& [key, count] : answers[0]) {
        EXPECT_EQ(key.second, core::to_code(CommandResultCode::SUCCESS));
    }
    std::filesystem::remove_all(dir);
}

TEST(TapeFile, IsTheSameWrittenOnOneThreadOrMany) {
    const TapeSpec spec = small_spec(40'000);
    const std::filesystem::path dir = scratch_dir("threads");
    const std::string one = (dir / "one.tape").string();
    const std::string many = (dir / "many.tape").string();
    ASSERT_TRUE(write_tape(spec, one, 1).ok);
    ASSERT_TRUE(write_tape(spec, many, 4).ok);
    const auto read = [](const std::string& path) {
        std::ifstream in{path, std::ios::binary};
        return std::vector<char>{std::istreambuf_iterator<char>{in}, {}};
    };
    EXPECT_EQ(read(one), read(many));
    std::filesystem::remove_all(dir);
}

TEST(TapeFile, RebasesItsIdsByTheLapAndLeavesTheWarmUpsTailOut) {
    const TapeSpec spec = small_spec(30'000);
    const std::filesystem::path dir = scratch_dir("rebase");
    const std::string path = (dir / "t.tape").string();
    ASSERT_TRUE(write_tape(spec, path, 2).ok);
    std::string error;
    const auto tape = TapeFile::open(path, false, error);
    ASSERT_NE(tape, nullptr) << error;
    std::vector<OrderCommand> first(kFrameCommands);
    std::vector<OrderCommand> second(kFrameCommands);
    std::vector<OrderCommand> warm(kFrameCommands);
    FrameScratch scratch;
    std::int64_t left_out = 0;
    for (std::size_t frame = 0; frame < tape->frames(); ++frame) {
        const std::int64_t a = decode_frame(*tape, frame, 1, first, scratch);
        const std::int64_t b = decode_frame(*tape, frame, 2, second, scratch);
        const std::int64_t w = decode_frame(*tape, frame, 0, warm, scratch);
        ASSERT_EQ(a, b);
        ASSERT_LE(w, a);
        left_out += a - w;
        for (std::int64_t i = 0; i < a; ++i) {
            const OrderCommand& x = first[static_cast<std::size_t>(i)];
            const OrderCommand& y = second[static_cast<std::size_t>(i)];
            EXPECT_EQ(y.order_id - x.order_id, x.order_id >= kFirstLapId ? spec.commands : 0);
            EXPECT_EQ(x.command, y.command);
            EXPECT_EQ(x.price, y.price);
        }
    }
    EXPECT_GT(left_out, 0);
    std::filesystem::remove_all(dir);
}

TEST(TapePlayer, HandsOutTheFramesInOrderLapAfterLap) {
    const TapeSpec spec = small_spec(20'000);
    const std::filesystem::path dir = scratch_dir("player");
    const std::string path = (dir / "t.tape").string();
    ASSERT_TRUE(write_tape(spec, path, 2).ok);
    std::string error;
    const auto tape = TapeFile::open(path, true, error);
    ASSERT_NE(tape, nullptr) << error;
    TapePlayer player{*tape, 3, {}};
    std::vector<OrderCommand> expected(kFrameCommands);
    FrameScratch scratch;
    int lap_ends = 0;
    for (std::size_t g = 0; g < 3 * tape->frames() + 2; ++g) {
        const TapePlayer::Batch batch = player.next();
        const auto lap = static_cast<std::int64_t>(g / tape->frames());
        const std::int64_t count = decode_frame(*tape, g % tape->frames(), lap, expected, scratch);
        ASSERT_EQ(batch.lap, lap);
        ASSERT_EQ(static_cast<std::int64_t>(batch.commands.size()), count);
        for (std::int64_t i = 0; i < count; ++i) {
            ASSERT_EQ(batch.commands[static_cast<std::size_t>(i)].order_id,
                      expected[static_cast<std::size_t>(i)].order_id);
        }
        lap_ends += batch.lap_end ? 1 : 0;
    }
    EXPECT_EQ(lap_ends, 3);
    EXPECT_FALSE(player.failed());
    std::filesystem::remove_all(dir);
}

TEST(TapeFile, RefusesOneThatIsNotWhole) {
    const TapeSpec spec = small_spec(10'000);
    const std::filesystem::path dir = scratch_dir("whole");
    const std::string path = (dir / "t.tape").string();
    ASSERT_TRUE(write_tape(spec, path, 2).ok);
    std::string error;
    ASSERT_NE(TapeFile::open(path, false, error), nullptr) << error;
    const auto bytes = [&] {
        std::ifstream in{path, std::ios::binary};
        return std::vector<char>{std::istreambuf_iterator<char>{in}, {}};
    }();
    const auto open_changed = [&](auto&& change) {
        std::vector<char> copy = bytes;
        change(copy);
        const std::string other = (dir / "changed.tape").string();
        std::ofstream{other, std::ios::binary}.write(copy.data(),
                                                     static_cast<std::streamsize>(copy.size()));
        std::string why;
        return TapeFile::open(other, true, why) == nullptr && !why.empty();
    };
    TapeHeader header;
    std::memcpy(&header, bytes.data(), sizeof header);
    EXPECT_TRUE(open_changed([](std::vector<char>& b) { b.resize(b.size() - 8); }));
    EXPECT_TRUE(open_changed([](std::vector<char>& b) { b[0] = 'X'; }));
    EXPECT_TRUE(open_changed([&](std::vector<char>& b) {
        TapeHeader h = header;
        h.complete = 0;
        std::memcpy(b.data(), &h, sizeof h);
    }));
    EXPECT_TRUE(open_changed([&](std::vector<char>& b) {
        TapeHeader h = header;
        h.generator = kGeneratorVersion + 1;
        std::memcpy(b.data(), &h, sizeof h);
    }));
    EXPECT_TRUE(open_changed([&](std::vector<char>& b) {
        TapeHeader h = header;
        h.commands += static_cast<std::int64_t>(kFrameCommands);
        std::memcpy(b.data(), &h, sizeof h);
    }));
    std::filesystem::remove_all(dir);
}

TEST(TapeLapCheck, SaysWhetherALapAnsweredAsTheOneBefore) {
    LapCheck check{std::vector<std::uint64_t>{10, 20, 30}};
    const LapCheck::Lap one = check.end(std::vector<std::uint64_t>{15, 27, 30});
    EXPECT_TRUE(one.first);
    EXPECT_TRUE(one.same);
    EXPECT_EQ(one.commands, 12U);
    const LapCheck::Lap two = check.end(std::vector<std::uint64_t>{20, 34, 30});
    EXPECT_FALSE(two.first);
    EXPECT_TRUE(two.same);
    EXPECT_EQ(two.commands, 12U);
    const LapCheck::Lap three = check.end(std::vector<std::uint64_t>{25, 40, 31});
    EXPECT_FALSE(three.same);
    EXPECT_EQ(three.commands, 12U);
    EXPECT_EQ(three.differing, (std::vector<std::size_t>{1, 2}));
    EXPECT_EQ(three.before, (std::vector<std::uint64_t>{5, 7, 0}));
    EXPECT_EQ(three.now, (std::vector<std::uint64_t>{5, 6, 1}));
    EXPECT_TRUE(check.end(std::vector<std::uint64_t>{30, 46, 32}).same);
    EXPECT_THROW(static_cast<void>(check.end(std::vector<std::uint64_t>{1, 2})), std::logic_error);
}

TEST(TapeLapCheck, CountsTheLapsTheFewestFundsLast) {
    using Funds = std::vector<std::array<std::int64_t, 2>>;
    // The second account's quote falls by 30 a lap and has 300 left: 10 laps.
    EXPECT_DOUBLE_EQ(
        laps_funded(Funds{{1'000, 1'000}, {500, 330}}, Funds{{1'100, 990}, {520, 300}}), 10.0);
    EXPECT_TRUE(std::isinf(laps_funded(Funds{{1, 2}}, Funds{{1, 3}})));
    EXPECT_DOUBLE_EQ(laps_funded(Funds{{5, 5}}, Funds{{0, 5}}), 0.0);
}

TEST(TapeSpecTest, RefusesWhatCannotCircle) {
    TapeSpec spec = small_spec(1'000);
    EXPECT_TRUE(refusal(spec).empty());
    spec.workload.margin = true;
    EXPECT_FALSE(refusal(spec).empty());
    spec = small_spec(1'000);
    spec.workload.venue_own_stp_share = 0.1;
    EXPECT_FALSE(refusal(spec).empty());
    spec = small_spec(0);
    EXPECT_FALSE(refusal(spec).empty());
    EXPECT_NE(file_name(small_spec(1'000)), file_name(small_spec(1'001)));
}

} // namespace
} // namespace oeme::bench::tape
