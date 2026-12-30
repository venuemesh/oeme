// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/journal.hpp"

#include "oeme/core/common/compression.hpp"
#include "oeme/core/model/core_command.hpp"

#include <gtest/gtest.h>

#include <string_view>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace oeme::core {
namespace {

struct Replayed {
    OrderCommand cmd;
    std::int64_t sequence = 0;
};

[[nodiscard]] bool round_trip(const OrderCommand& cmd, std::int64_t sequence, Replayed& out) {
    BytesWriter writer;
    write_journal_record(writer, cmd, sequence);

    std::vector<Replayed> replayed;
    const bool ok =
        read_journal_records(writer.bytes(), [&replayed](const OrderCommand& c, std::int64_t s) {
            replayed.push_back({c, s});
        });
    if (!ok || replayed.size() != 1) {
        return false;
    }
    out = replayed.front();
    return true;
}

OrderCommand header_fields(OrderCommandType type) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.timestamp = 1'700'000'000'123;
    cmd.service_flags = 1;
    cmd.events_group = 42;
    return cmd;
}

TEST(Journal, KeepsEveryMutatingCommandAndNothingElse) {
    EXPECT_TRUE(is_journaled(OrderCommandType::PLACE_ORDER));
    EXPECT_TRUE(is_journaled(OrderCommandType::CANCEL_ORDER));
    EXPECT_TRUE(is_journaled(OrderCommandType::MOVE_ORDER));
    EXPECT_TRUE(is_journaled(OrderCommandType::REDUCE_ORDER));
    EXPECT_TRUE(is_journaled(OrderCommandType::ADD_USER));
    EXPECT_TRUE(is_journaled(OrderCommandType::BALANCE_ADJUSTMENT));
    EXPECT_TRUE(is_journaled(OrderCommandType::SUSPEND_USER));
    EXPECT_TRUE(is_journaled(OrderCommandType::RESUME_USER));
    EXPECT_TRUE(is_journaled(OrderCommandType::BINARY_DATA_COMMAND));
    EXPECT_TRUE(is_journaled(OrderCommandType::RESET));
    EXPECT_TRUE(is_journaled(OrderCommandType::PERSIST_STATE_RISK));
    EXPECT_TRUE(is_journaled(OrderCommandType::WITHDRAW_HOLD));
    EXPECT_TRUE(is_journaled(OrderCommandType::WITHDRAW_SETTLE));
    EXPECT_TRUE(is_journaled(OrderCommandType::WITHDRAW_CANCEL));

    EXPECT_FALSE(is_journaled(OrderCommandType::PERSIST_STATE_MATCHING));
    EXPECT_FALSE(is_journaled(OrderCommandType::ORDER_BOOK_REQUEST));
    EXPECT_FALSE(is_journaled(OrderCommandType::BINARY_DATA_QUERY));
    EXPECT_FALSE(is_journaled(OrderCommandType::GROUPING_CONTROL));
    EXPECT_FALSE(is_journaled(OrderCommandType::NOP));
    EXPECT_FALSE(is_journaled(OrderCommandType::SHUTDOWN_SIGNAL));
    EXPECT_FALSE(is_journaled(OrderCommandType::RESERVED_COMPRESSED));
}

TEST(Journal, TheHeaderSurvivesForEveryCommand) {
    for (const OrderCommandType type :
         {OrderCommandType::ADD_USER, OrderCommandType::RESET, OrderCommandType::PERSIST_STATE_RISK,
          OrderCommandType::CANCEL_ORDER}) {
        OrderCommand cmd = header_fields(type);
        cmd.uid = 501;
        cmd.symbol = 241;
        cmd.order_id = 77;

        Replayed out;
        ASSERT_TRUE(round_trip(cmd, 9'001, out)) << name(type);
        EXPECT_EQ(out.sequence, 9'001) << name(type);
        EXPECT_EQ(out.cmd.command, type);
        EXPECT_EQ(out.cmd.timestamp, cmd.timestamp) << name(type);
        EXPECT_EQ(out.cmd.service_flags, cmd.service_flags) << name(type);
        EXPECT_EQ(out.cmd.events_group, cmd.events_group) << name(type);
    }
}

TEST(Journal, AClientIdentityFollowsThePayloadOfEveryCommand) {
    for (const OrderCommandType type :
         {OrderCommandType::PLACE_ORDER, OrderCommandType::CANCEL_ORDER,
          OrderCommandType::MOVE_ORDER, OrderCommandType::REDUCE_ORDER, OrderCommandType::ADD_USER,
          OrderCommandType::BALANCE_ADJUSTMENT, OrderCommandType::BINARY_DATA_COMMAND,
          OrderCommandType::RESET, OrderCommandType::PERSIST_STATE_RISK}) {
        OrderCommand cmd = header_fields(type);
        cmd.uid = 503;
        cmd.symbol = 241;
        cmd.order_id = 99;
        cmd.price = 15'000;
        cmd.size = 4;
        cmd.user_cookie = 7;
        if (type == OrderCommandType::BALANCE_ADJUSTMENT) {
            cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        }
        cmd.session_id = 4'242;
        cmd.client_seq = 9'000'000'000'001;

        Replayed plain;
        OrderCommand bare = cmd;
        bare.session_id = 0;
        bare.client_seq = 0;
        ASSERT_TRUE(round_trip(bare, 11, plain)) << name(type);
        EXPECT_EQ(plain.cmd.session_id, 0) << name(type);
        EXPECT_EQ(plain.cmd.client_seq, 0) << name(type);

        Replayed out;
        ASSERT_TRUE(round_trip(cmd, 12, out)) << name(type);
        EXPECT_EQ(out.cmd.session_id, 4'242) << name(type);
        EXPECT_EQ(out.cmd.client_seq, 9'000'000'000'001) << name(type);
        EXPECT_EQ(out.cmd.service_flags, 1)
            << name(type) << ": the identity bit is not the caller's";
        EXPECT_EQ(out.cmd.user_cookie, plain.cmd.user_cookie) << name(type);
        EXPECT_EQ(out.cmd.uid, plain.cmd.uid) << name(type);
    }
}

TEST(Journal, AnIdentityCostsTwelveBytesAndACommandWithoutOneCostsNothing) {
    OrderCommand cmd = header_fields(OrderCommandType::CANCEL_ORDER);
    cmd.uid = 1;
    cmd.symbol = 2;
    cmd.order_id = 3;
    BytesWriter without;
    write_journal_record(without, cmd, 1);
    cmd.session_id = 5;
    cmd.client_seq = 6;
    BytesWriter with;
    write_journal_record(with, cmd, 1);
    EXPECT_EQ(with.bytes().size(), without.bytes().size() + 12U);
}

TEST(Journal, ARecordThatAnnouncesAnIdentityAndHasNoneIsDamage) {
    OrderCommand cmd = header_fields(OrderCommandType::RESET);
    cmd.session_id = 1;
    cmd.client_seq = 1;
    BytesWriter writer;
    write_journal_record(writer, cmd, 1);
    std::vector<std::byte> bytes(writer.bytes().begin(), writer.bytes().end());
    // The trailer is the last twelve bytes: zero both numbers.
    for (std::size_t i = bytes.size() - 12; i < bytes.size(); ++i) {
        bytes[i] = std::byte{0};
    }
    EXPECT_FALSE(read_journal_records(bytes, [](const OrderCommand&, std::int64_t) {}));
}

/// The record's service flags, a big-endian i32 after the code, the sequence and the time.
constexpr std::size_t kFlagsLowByte = 1 + 8 + 8 + 3;
constexpr std::ptrdiff_t kAfterFlags = 1 + 8 + 8 + 4;

std::vector<std::byte> record_of(const OrderCommand& cmd, std::int64_t sequence) {
    BytesWriter writer;
    write_journal_record(writer, cmd, sequence);
    return {writer.bytes().begin(), writer.bytes().end()};
}

std::vector<OrderCommand> operated_commands() {
    std::vector<OrderCommand> out;
    for (const OrderCommandType type :
         {OrderCommandType::ADD_USER, OrderCommandType::SUSPEND_USER,
          OrderCommandType::BALANCE_ADJUSTMENT, OrderCommandType::SET_MARK_PRICE,
          OrderCommandType::LIQUIDATE, OrderCommandType::WITHDRAW_HOLD,
          OrderCommandType::BINARY_DATA_COMMAND, OrderCommandType::CANCEL_ORDER}) {
        OrderCommand cmd = header_fields(type);
        cmd.uid = 503;
        cmd.symbol = 15;
        cmd.order_id = 99;
        cmd.price = 15'000;
        if (type == OrderCommandType::BALANCE_ADJUSTMENT) {
            cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        }
        out.push_back(cmd);
    }
    return out;
}

TEST(Journal, AnOperatorRoundTripsAfterThePayloadAndTheIdentity) {
    for (OrderCommand cmd : operated_commands()) {
        const OrderCommand bare = cmd;
        cmd.session_id = 4'242;
        cmd.client_seq = 9'000'000'000'001;
        // Above INT32_MAX: the trailer is unsigned.
        set_command_operator(cmd, 4'000'000'000U);
        ASSERT_EQ(command_operator(cmd), 4'000'000'000U);

        Replayed out;
        ASSERT_TRUE(round_trip(cmd, 12, out)) << name(cmd.command);
        EXPECT_EQ(command_operator(out.cmd), 4'000'000'000U) << name(cmd.command);
        EXPECT_EQ(out.cmd.stop_price, 4'000'000'000) << name(cmd.command);
        EXPECT_EQ(out.cmd.session_id, 4'242) << name(cmd.command);
        EXPECT_EQ(out.cmd.client_seq, 9'000'000'000'001) << name(cmd.command);
        EXPECT_EQ(out.cmd.service_flags, 1)
            << name(cmd.command) << ": the trailers' bits are not the caller's";
        Replayed plain;
        ASSERT_TRUE(round_trip(bare, 12, plain)) << name(cmd.command);
        EXPECT_EQ(out.cmd.uid, plain.cmd.uid) << name(cmd.command);
        EXPECT_EQ(out.cmd.order_id, plain.cmd.order_id) << name(cmd.command);
        EXPECT_EQ(out.cmd.price, plain.cmd.price) << name(cmd.command);

        // Four bytes, the last of the record, after the identity's twelve.
        OrderCommand identified = cmd;
        identified.stop_price = 0;
        const std::vector<std::byte> with = record_of(cmd, 12);
        const std::vector<std::byte> without = record_of(identified, 12);
        ASSERT_EQ(with.size(), without.size() + 4U) << name(cmd.command);
        EXPECT_TRUE(
            std::equal(without.begin() + kAfterFlags, without.end(), with.begin() + kAfterFlags))
            << name(cmd.command) << ": the payload and the identity keep their shape";
        EXPECT_EQ(with[kFlagsLowByte] & std::byte{4}, std::byte{4}) << name(cmd.command);
        EXPECT_EQ(without[kFlagsLowByte] & std::byte{4}, std::byte{0}) << name(cmd.command);
        EXPECT_EQ(std::vector<std::byte>(with.end() - 4, with.end()),
                  (std::vector<std::byte>{std::byte{0xEE}, std::byte{0x6B}, std::byte{0x28},
                                          std::byte{0x00}}))
            << name(cmd.command);
        OrderCommand anonymous = bare;
        set_command_operator(anonymous, 7);
        ASSERT_TRUE(round_trip(anonymous, 13, out)) << name(cmd.command);
        EXPECT_EQ(command_operator(out.cmd), 7U) << name(cmd.command);
        EXPECT_EQ(out.cmd.session_id, 0) << name(cmd.command);
        EXPECT_EQ(record_of(anonymous, 13).size(), record_of(bare, 13).size() + 4U);

        CommandArena arena{1};
        load_command(arena[0], cmd);
        BytesWriter core_writer;
        write_journal_record(core_writer, arena[0], 12, cmd.events_group);
        EXPECT_EQ(std::vector<std::byte>(core_writer.bytes().begin(), core_writer.bytes().end()),
                  with)
            << name(cmd.command);
        OrderCommand none = bare;
        load_command(arena[0], none);
        BytesWriter core_none;
        write_journal_record(core_none, arena[0], 13, none.events_group);
        EXPECT_EQ(std::vector<std::byte>(core_none.bytes().begin(), core_none.bytes().end()),
                  record_of(none, 13))
            << name(cmd.command) << ": no operator, no trailer";
    }
}

TEST(Journal, ARecordWhoseBit2PromisesAnOperatorThatIsNotThereIsRefused) {
    // Bit 2 promises the operator's four bytes after the payload and the identity.
    for (const OrderCommand& base : operated_commands()) {
        OrderCommand cmd = base;
        cmd.session_id = 5;
        cmd.client_seq = 6;
        std::vector<std::byte> bytes = record_of(cmd, 21);
        bytes[kFlagsLowByte] |= std::byte{4};
        EXPECT_FALSE(read_journal_records(bytes, [](const OrderCommand&, std::int64_t) {}))
            << name(cmd.command);
    }
}

TEST(Journal, AnOperatorOfZeroOrOnAPlacementIsRefused) {
    OrderCommand mark = header_fields(OrderCommandType::SET_MARK_PRICE);
    mark.symbol = 301;
    mark.price = 1'234;
    set_command_operator(mark, 7);
    std::vector<std::byte> zero = record_of(mark, 3);
    ASSERT_EQ(zero.back(), std::byte{7});
    zero.back() = std::byte{0};
    EXPECT_FALSE(read_journal_records(zero, [](const OrderCommand&, std::int64_t) {}));
    std::vector<std::byte> cut = record_of(mark, 3);
    cut.pop_back();
    EXPECT_FALSE(read_journal_records(cut, [](const OrderCommand&, std::int64_t) {}));

    OrderCommand place = header_fields(OrderCommandType::PLACE_ORDER);
    place.uid = 7;
    place.symbol = 240;
    place.order_id = 1;
    place.price = 1'000;
    place.size = 50;
    std::vector<std::byte> placed = record_of(place, 4);
    placed[kFlagsLowByte] |= std::byte{4};
    for (const std::byte b : {std::byte{0}, std::byte{0}, std::byte{0}, std::byte{7}}) {
        placed.push_back(b);
    }
    EXPECT_FALSE(read_journal_records(placed, [](const OrderCommand&, std::int64_t) {}));

    Replayed back;
    ASSERT_TRUE(round_trip(mark, 3, back));
    EXPECT_EQ(command_operator(back.cmd), 7U);
}

TEST(Journal, APlacementsStopPriceIsNoOperator) {
    OrderCommand stop = header_fields(OrderCommandType::PLACE_ORDER);
    stop.uid = 7;
    stop.symbol = 240;
    stop.order_id = 1;
    stop.price = 1'000;
    stop.size = 50;
    stop.stop_price = 990;
    EXPECT_EQ(command_operator(stop), 0U);
    set_command_operator(stop, 31);
    EXPECT_EQ(stop.stop_price, 990) << "a placement is left as it is";
    const std::vector<std::byte> bytes = record_of(stop, 5);
    EXPECT_EQ(bytes[kFlagsLowByte] & std::byte{4}, std::byte{0}) << "no operator's bit";
    Replayed back;
    ASSERT_TRUE(round_trip(stop, 5, back));
    EXPECT_EQ(back.cmd.stop_price, 990) << "the trigger price, kept as the placement's own";
    EXPECT_EQ(command_operator(back.cmd), 0U);
    CommandArena arena{1};
    load_command(arena[0], stop);
    BytesWriter core_writer;
    write_journal_record(core_writer, arena[0], 5, stop.events_group);
    EXPECT_EQ(std::vector<std::byte>(core_writer.bytes().begin(), core_writer.bytes().end()),
              bytes);

    OrderCommand mark = header_fields(OrderCommandType::SET_MARK_PRICE);
    mark.symbol = 301;
    mark.price = 1'234;
    OrderCommand plain = mark;
    for (const std::int64_t outside : {std::int64_t{-1}, std::int64_t{0x1'0000'0000}}) {
        mark.stop_price = outside;
        EXPECT_EQ(command_operator(mark), 0U) << outside;
        EXPECT_EQ(record_of(mark, 6), record_of(plain, 6)) << outside;
    }
}

TEST(Journal, APlaceOrderKeepsEveryInputField) {
    for (const OrderAction action : {OrderAction::ASK, OrderAction::BID}) {
        for (const OrderType type : {OrderType::GTC, OrderType::IOC, OrderType::FOK_BUDGET,
                                     OrderType::IOC_BUDGET, OrderType::FOK}) {
            OrderCommand cmd = header_fields(OrderCommandType::PLACE_ORDER);
            cmd.uid = 502;
            cmd.symbol = 241;
            cmd.order_id = 12'345;
            cmd.price = 81'599;
            cmd.reserve_bid_price = 82'000;
            cmd.size = 40;
            cmd.user_cookie = -7;
            cmd.action = action;
            cmd.order_type = type;

            Replayed out;
            ASSERT_TRUE(round_trip(cmd, 5, out));
            EXPECT_EQ(out.cmd.uid, cmd.uid);
            EXPECT_EQ(out.cmd.symbol, cmd.symbol);
            EXPECT_EQ(out.cmd.order_id, cmd.order_id);
            EXPECT_EQ(out.cmd.price, cmd.price);
            EXPECT_EQ(out.cmd.reserve_bid_price, cmd.reserve_bid_price);
            EXPECT_EQ(out.cmd.size, cmd.size);
            EXPECT_EQ(out.cmd.user_cookie, cmd.user_cookie);
            // The one packed field: action and type share a byte.
            EXPECT_EQ(out.cmd.action, action) << name(type);
            EXPECT_EQ(out.cmd.order_type, type) << name(action);
        }
    }
}

TEST(Journal, ABalanceAdjustmentKeepsItsOverloadedFields) {
    for (const BalanceAdjustmentType type :
         {BalanceAdjustmentType::ADJUSTMENT, BalanceAdjustmentType::SUSPEND}) {
        OrderCommand cmd = header_fields(OrderCommandType::BALANCE_ADJUSTMENT);
        cmd.uid = 503;
        cmd.symbol = 15;
        cmd.order_id = 88;
        cmd.price = -12'345;
        cmd.order_type = static_cast<OrderType>(to_code(type));

        Replayed out;
        ASSERT_TRUE(round_trip(cmd, 6, out));
        EXPECT_EQ(out.cmd.uid, cmd.uid);
        EXPECT_EQ(out.cmd.symbol, cmd.symbol);
        EXPECT_EQ(out.cmd.order_id, cmd.order_id);
        EXPECT_EQ(out.cmd.price, cmd.price);
        EXPECT_EQ(to_code(out.cmd.order_type), to_code(type));
    }
}

TEST(Journal, ABinaryFrameKeepsItsWordsAndItsLastFlag) {
    for (const std::int32_t symbol : {0, -1}) {
        OrderCommand cmd = header_fields(OrderCommandType::BINARY_DATA_COMMAND);
        cmd.symbol = symbol;
        cmd.order_id = 1;
        cmd.price = 2;
        cmd.reserve_bid_price = 3;
        cmd.size = 4;
        cmd.uid = 5;
        cmd.user_cookie = 909;

        Replayed out;
        ASSERT_TRUE(round_trip(cmd, 7, out));
        EXPECT_EQ(out.cmd.symbol, symbol) << "the last-frame flag did not survive";
        EXPECT_EQ(out.cmd.order_id, 1);
        EXPECT_EQ(out.cmd.price, 2);
        EXPECT_EQ(out.cmd.reserve_bid_price, 3);
        EXPECT_EQ(out.cmd.size, 4);
        EXPECT_EQ(out.cmd.uid, 5);
        EXPECT_EQ(out.cmd.user_cookie, 909);
    }
}

std::vector<std::byte> block_of(std::size_t count, JournalWriter::Config config) {
    JournalWriter writer{config};
    for (std::size_t i = 0; i < count; ++i) {
        OrderCommand cmd = header_fields(OrderCommandType::PLACE_ORDER);
        cmd.uid = 500 + static_cast<std::int64_t>(i % 7);
        cmd.symbol = 240;
        cmd.order_id = static_cast<std::int64_t>(i);
        cmd.price = 1'000 + static_cast<std::int64_t>(i % 50);
        cmd.size = 1 + static_cast<std::int64_t>(i % 9);
        writer.append(cmd, static_cast<std::int64_t>(i));
    }
    // Copied out, without the frame header: the writer reuses its buffer on the next call.
    const std::span<const std::byte> frame = writer.take_block();
    return std::vector<std::byte>{frame.begin() + static_cast<std::ptrdiff_t>(kFrameHeaderBytes),
                                  frame.end()};
}

TEST(Journal, ASmallFlushGoesOutRaw) {
    const std::vector<std::byte> block = block_of(1, {.compress_threshold = 2048});
    ASSERT_FALSE(block.empty());
    EXPECT_NE(static_cast<std::int8_t>(block.front()), kCompressedBlockMarker);

    std::vector<Replayed> replayed;
    EXPECT_TRUE(read_journal_records(
        block, [&replayed](const OrderCommand& c, std::int64_t s) { replayed.push_back({c, s}); }));
    EXPECT_EQ(replayed.size(), 1U);
}

TEST(Journal, ALargeFlushGoesOutAsABlockAndComesBackWhole) {
    const std::vector<std::byte> block = block_of(500, {.compress_threshold = 2048});
    ASSERT_FALSE(block.empty());
    EXPECT_EQ(static_cast<std::int8_t>(block.front()), kCompressedBlockMarker)
        << "a flush above the threshold should have been framed as a block";

    std::vector<Replayed> replayed;
    ASSERT_TRUE(read_journal_records(
        block, [&replayed](const OrderCommand& c, std::int64_t s) { replayed.push_back({c, s}); }));

    ASSERT_EQ(replayed.size(), 500U);
    for (std::size_t i = 0; i < replayed.size(); ++i) {
        EXPECT_EQ(replayed[i].sequence, static_cast<std::int64_t>(i));
        EXPECT_EQ(replayed[i].cmd.order_id, static_cast<std::int64_t>(i));
        EXPECT_EQ(replayed[i].cmd.price, 1'000 + static_cast<std::int64_t>(i % 50));
    }
}

TEST(Journal, ABlockTakesTheFastCompressor) {
    const std::vector<std::byte> raw = block_of(3'000, {.compress_threshold = 1U << 30});
    const std::vector<std::byte> block = block_of(3'000, {.compress_threshold = 2048});
    ASSERT_EQ(static_cast<std::int8_t>(block.front()), kCompressedBlockMarker);

    const std::size_t fast = compress_block(raw, CompressionLevel::FAST).size();
    const std::size_t high = compress_block(raw, CompressionLevel::HIGH).size();
    ASSERT_LT(high, fast) << "the two compressors agree on these records; use more of them";

    // The marker and the two lengths are nine bytes; the rest is the block.
    EXPECT_EQ(block.size(), 9 + fast) << "the block is not what the fast compressor produces";
}

TEST(Journal, RecordsTooLargeForABlockGoOutRaw) {
    const std::vector<std::byte> block =
        block_of(20'000, {.buffer_size = 4U << 20, .compress_threshold = 2048});

    ASSERT_GT(block.size(), kMaxBlockBytes) << "not enough records to reach the limit";
    EXPECT_NE(static_cast<std::int8_t>(block.front()), kCompressedBlockMarker)
        << "records past what a block can describe were framed as one anyway";

    std::size_t seen = 0;
    EXPECT_TRUE(
        read_journal_records(block, [&seen](const OrderCommand&, std::int64_t) { ++seen; }));
    EXPECT_EQ(seen, 20'000U);
}

TEST(Journal, AWriterNotFlushedInTimeGrowsAndLosesNothing) {
    const std::vector<std::byte> block =
        block_of(300, {.buffer_size = 512, .compress_threshold = 1U << 30});
    std::vector<std::int64_t> ids;
    EXPECT_TRUE(read_journal_records(block, [&ids](const OrderCommand& cmd, std::int64_t sequence) {
        EXPECT_EQ(cmd.order_id, sequence);
        EXPECT_EQ(cmd.price, 1'000 + sequence % 50);
        ids.push_back(cmd.order_id);
    }));
    ASSERT_EQ(ids.size(), 300U);
    for (std::size_t i = 0; i < ids.size(); ++i) {
        ASSERT_EQ(ids[i], static_cast<std::int64_t>(i));
    }

    const std::vector<std::byte> packed =
        block_of(300, {.buffer_size = 512, .compress_threshold = 2048});
    EXPECT_EQ(static_cast<std::int8_t>(packed.front()), kCompressedBlockMarker);
    std::size_t seen = 0;
    EXPECT_TRUE(
        read_journal_records(packed, [&seen](const OrderCommand&, std::int64_t) { ++seen; }));
    EXPECT_EQ(seen, 300U);
}

TEST(Journal, SeveralBlocksInARowAreOneStream) {
    std::vector<std::byte> file;
    for (const std::size_t count : {1U, 400U, 2U, 900U}) {
        const std::vector<std::byte> block = block_of(count, {.compress_threshold = 2048});
        file.insert(file.end(), block.begin(), block.end());
    }

    std::size_t seen = 0;
    EXPECT_TRUE(read_journal_records(file, [&seen](const OrderCommand&, std::int64_t) { ++seen; }));
    EXPECT_EQ(seen, 1U + 400U + 2U + 900U);
}

TEST(Journal, AWriterAsksToBeFlushedBeforeARecordCouldBeSplit) {
    JournalWriter writer{{.buffer_size = 1024, .compress_threshold = 1U << 20}};
    EXPECT_FALSE(writer.should_flush());

    std::size_t appended = 0;
    while (!writer.should_flush() && appended < 10'000) {
        OrderCommand cmd = header_fields(OrderCommandType::ADD_USER);
        cmd.uid = static_cast<std::int64_t>(appended);
        writer.append(cmd, static_cast<std::int64_t>(appended));
        ++appended;
    }

    EXPECT_TRUE(writer.should_flush());
    EXPECT_LT(writer.pending_bytes(), 1024U) << "the buffer was allowed to overrun";
}

TEST(Journal, ACommandTheJournalDoesNotKeepIsSilentlySkipped) {
    JournalWriter writer;
    OrderCommand query = header_fields(OrderCommandType::BINARY_DATA_QUERY);
    writer.append(query, 1);
    EXPECT_TRUE(writer.empty());
    EXPECT_TRUE(writer.take_block().empty());
}

TEST(Journal, ATruncatedRecordIsRefused) {
    OrderCommand cmd = header_fields(OrderCommandType::PLACE_ORDER);
    cmd.uid = 1;
    cmd.symbol = 2;
    cmd.size = 3;

    BytesWriter writer;
    write_journal_record(writer, cmd, 1);

    for (std::size_t length = 1; length < writer.bytes().size(); ++length) {
        std::size_t seen = 0;
        const bool ok =
            read_journal_records(std::span{writer.bytes()}.first(length),
                                 [&seen](const OrderCommand&, std::int64_t) { ++seen; });
        EXPECT_FALSE(ok) << "accepted " << length << " bytes of a record";
        EXPECT_EQ(seen, 0U) << "replayed a command from " << length << " bytes";
    }
}

TEST(Journal, ACommandCodeThatNamesNothingIsRefused) {
    BytesWriter writer;
    writer.write_i8(77);
    writer.write_i64(1);
    writer.write_i64(2);
    writer.write_i32(0);
    writer.write_i64(0);

    std::size_t seen = 0;
    EXPECT_FALSE(read_journal_records(writer.bytes(),
                                      [&seen](const OrderCommand&, std::int64_t) { ++seen; }));
    EXPECT_EQ(seen, 0U);
}

TEST(Journal, ACommandTheJournalNeverWritesIsRefusedOnTheWayBackIn) {
    BytesWriter writer;
    writer.write_i8(to_code(OrderCommandType::NOP));
    writer.write_i64(1);
    writer.write_i64(2);
    writer.write_i32(0);
    writer.write_i64(0);

    EXPECT_FALSE(read_journal_records(writer.bytes(), [](const OrderCommand&, std::int64_t) {}));
}

TEST(Journal, ABlockInsideABlockIsRefused) {
    const std::vector<std::byte> inner = block_of(500, {.compress_threshold = 2048});
    ASSERT_EQ(static_cast<std::int8_t>(inner.front()), kCompressedBlockMarker);

    BytesWriter outer;
    outer.write_i8(kCompressedBlockMarker);
    outer.write_i32(static_cast<std::int32_t>(inner.size()));
    outer.write_i32(static_cast<std::int32_t>(inner.size()));
    outer.write_bytes(inner);

    EXPECT_FALSE(read_journal_records(outer.bytes(), [](const OrderCommand&, std::int64_t) {}));
}

TEST(Journal, ABlockWithAnImplausibleLengthIsRefused) {
    for (const std::int32_t length : {-1, static_cast<std::int32_t>(kMaxBlockBytes) + 1}) {
        BytesWriter writer;
        writer.write_i8(kCompressedBlockMarker);
        writer.write_i32(length);
        writer.write_i32(8);
        writer.write_i64(0);

        EXPECT_FALSE(read_journal_records(writer.bytes(), [](const OrderCommand&, std::int64_t) {}))
            << "accepted a compressed length of " << length;
    }

    BytesWriter short_file;
    short_file.write_i8(kCompressedBlockMarker);
    short_file.write_i32(1'000);
    short_file.write_i32(1'000);
    short_file.write_i64(0);
    EXPECT_FALSE(
        read_journal_records(short_file.bytes(), [](const OrderCommand&, std::int64_t) {}));
}

TEST(Journal, ABlockWhoseTwoLengthsDisagreeIsRefused) {
    const std::vector<std::byte> block = block_of(500, {.compress_threshold = 2048});
    ASSERT_EQ(static_cast<std::int8_t>(block.front()), kCompressedBlockMarker);

    std::vector<std::byte> tampered = block;
    // The original length is the big-endian int32 at byte 5; bump its low byte.
    const std::size_t original_length_offset = 5;
    tampered[original_length_offset + 3] = static_cast<std::byte>(
        static_cast<std::uint8_t>(tampered[original_length_offset + 3]) + 1U);

    EXPECT_FALSE(read_journal_records(tampered, [](const OrderCommand&, std::int64_t) {}));
}

TEST(Journal, WhatWasReadBeforeTheCorruptionIsStillDelivered) {
    const std::vector<std::byte> good = block_of(3, {.compress_threshold = 1U << 20});
    std::vector<std::byte> file = good;
    file.push_back(static_cast<std::byte>(77));

    std::size_t seen = 0;
    EXPECT_FALSE(
        read_journal_records(file, [&seen](const OrderCommand&, std::int64_t) { ++seen; }));
    EXPECT_EQ(seen, 3U) << "the records before the corruption were thrown away";
}

TEST(Journal, AMassCancelKeepsItsUserAndSymbol) {
    OrderCommand cmd = header_fields(OrderCommandType::CANCEL_ALL_ORDERS);
    cmd.uid = 4'711;
    cmd.symbol = 240;

    Replayed back;
    ASSERT_TRUE(round_trip(cmd, 99, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::CANCEL_ALL_ORDERS);
    EXPECT_EQ(back.cmd.uid, 4'711);
    EXPECT_EQ(back.cmd.symbol, 240);
    EXPECT_EQ(back.sequence, 99);
}

TEST(Journal, ThePlacementExtensionIsWrittenOnlyWhenUsed) {
    OrderCommand plain = header_fields(OrderCommandType::PLACE_ORDER);
    plain.uid = 7;
    plain.symbol = 240;
    plain.order_id = 1;
    plain.price = 1'000;
    plain.size = 50;
    OrderCommand iceberg = plain;
    iceberg.display_size = 5;
    OrderCommand stop = plain;
    stop.stop_price = 990;

    BytesWriter a;
    BytesWriter b;
    write_journal_record(a, plain, 1);
    write_journal_record(b, iceberg, 1);
    EXPECT_EQ(b.bytes().size(), a.bytes().size() + 16);

    for (const OrderCommand& cmd : {plain, iceberg, stop}) {
        Replayed back;
        ASSERT_TRUE(round_trip(cmd, 5, back));
        EXPECT_EQ(back.cmd.display_size, cmd.display_size);
        EXPECT_EQ(back.cmd.stop_price, cmd.stop_price);
        EXPECT_EQ(back.cmd.size, 50);
        EXPECT_EQ(back.cmd.order_type, cmd.order_type);
    }
}

TEST(Journal, AFlaggedExtensionOfZerosIsRefusedAndTheLastBitPromisesInstructions) {
    OrderCommand cmd = header_fields(OrderCommandType::PLACE_ORDER);
    cmd.uid = 7;
    cmd.symbol = 240;
    cmd.price = 1'000;
    cmd.size = 50;
    cmd.display_size = 5;
    BytesWriter out;
    write_journal_record(out, cmd, 1);
    std::vector<std::byte> bytes{out.bytes().begin(), out.bytes().end()};
    const std::size_t packed_at = bytes.size() - 17;
    ASSERT_EQ(std::to_integer<int>(bytes[packed_at]) & 0x20, 0x20);

    std::vector<std::byte> zeros = bytes;
    for (std::size_t i = packed_at + 1; i < zeros.size(); ++i) {
        zeros[i] = std::byte{0};
    }
    OrderCommand back;
    std::int64_t sequence = 0;
    BytesReader zeros_in{zeros};
    EXPECT_FALSE(read_journal_record(zeros_in, back, sequence));

    // Bit 7 of the packed byte promises an instructions byte after the record.
    std::vector<std::byte> flagged = bytes;
    flagged[packed_at] |= std::byte{0x80};
    BytesReader cut_in{flagged};
    EXPECT_FALSE(read_journal_record(cut_in, back, sequence));

    // Instructions: bit 0 post-only, bits 1-3 the order's own STP mode.
    const auto with = [&flagged](int instructions) {
        // Sized once and filled: a copy and a push_back trip g++ 14's -Wrestrict at -O3.
        std::vector<std::byte> record(flagged.size() + 1);
        std::copy(flagged.begin(), flagged.end(), record.begin());
        record.back() = static_cast<std::byte>(instructions);
        return record;
    };
    // Bits 4-7 are the order flags: 0x10 is a flag, not nothing.
    for (const int nothing : {0x00, 0x0A, 0x0E}) {
        const std::vector<std::byte> record = with(nothing);
        BytesReader in{record};
        EXPECT_FALSE(read_journal_record(in, back, sequence)) << nothing;
    }
    const std::vector<std::byte> post_only = with(0x01);
    BytesReader post_only_in{post_only};
    ASSERT_TRUE(read_journal_record(post_only_in, back, sequence));
    EXPECT_TRUE(back.post_only);
    EXPECT_EQ(back.stp, SelfTradePrevention::VENUE);
    EXPECT_EQ(back.display_size, 5) << "and the rest of the byte reads as before";

    const std::vector<std::byte> both =
        with(0x01 | (to_code(SelfTradePrevention::CANCEL_INCOMING) << 1));
    BytesReader both_in{both};
    ASSERT_TRUE(read_journal_record(both_in, back, sequence));
    EXPECT_TRUE(back.post_only);
    EXPECT_EQ(back.stp, SelfTradePrevention::CANCEL_INCOMING);

    BytesReader good_in{bytes};
    EXPECT_TRUE(read_journal_record(good_in, back, sequence));
    EXPECT_EQ(back.display_size, 5);
}

TEST(Journal, AnExpiryIsWrittenOnlyWhenUsedAndAfterTheOtherExtension) {
    // Bit 6 of the packed byte, and eight bytes after the fields of bit 5.
    OrderCommand plain = header_fields(OrderCommandType::PLACE_ORDER);
    plain.uid = 7;
    plain.symbol = 240;
    plain.order_id = 1;
    plain.price = 1'000;
    plain.size = 50;
    OrderCommand expiring = plain;
    expiring.expire_time = 1'700'000'000'123;
    OrderCommand both = expiring;
    both.order_type = OrderType::STOP_LIMIT;
    both.stop_price = 990;

    BytesWriter a;
    BytesWriter b;
    BytesWriter c;
    write_journal_record(a, plain, 1);
    write_journal_record(b, expiring, 1);
    write_journal_record(c, both, 1);
    EXPECT_EQ(b.bytes().size(), a.bytes().size() + 8);
    EXPECT_EQ(c.bytes().size(), a.bytes().size() + 24);
    EXPECT_EQ(std::to_integer<int>(b.bytes()[b.bytes().size() - 9]) & 0x60, 0x40);
    EXPECT_EQ(std::to_integer<int>(c.bytes()[c.bytes().size() - 25]) & 0x60, 0x60);

    for (const OrderCommand& cmd : {plain, expiring, both}) {
        Replayed back;
        ASSERT_TRUE(round_trip(cmd, 5, back));
        EXPECT_EQ(back.cmd.expire_time, cmd.expire_time);
        EXPECT_EQ(back.cmd.stop_price, cmd.stop_price);
        EXPECT_EQ(back.cmd.order_type, cmd.order_type);
        EXPECT_EQ(back.cmd.size, 50);
    }
}

TEST(Journal, AFlaggedExpiryOfZeroIsRefused) {
    OrderCommand cmd = header_fields(OrderCommandType::PLACE_ORDER);
    cmd.uid = 7;
    cmd.symbol = 240;
    cmd.price = 1'000;
    cmd.size = 50;
    cmd.expire_time = 5;
    BytesWriter out;
    write_journal_record(out, cmd, 1);
    std::vector<std::byte> bytes{out.bytes().begin(), out.bytes().end()};
    for (std::size_t i = bytes.size() - 8; i < bytes.size(); ++i) {
        bytes[i] = std::byte{0};
    }
    OrderCommand back;
    std::int64_t sequence = 0;
    BytesReader in{bytes};
    EXPECT_FALSE(read_journal_record(in, back, sequence));
}

TEST(Journal, ATickKeepsItsSymbolAndItsTime) {
    OrderCommand tick = header_fields(OrderCommandType::TIME_TICK);
    tick.symbol = 301;
    tick.timestamp = 1'700'000'000'456;
    Replayed back;
    ASSERT_TRUE(round_trip(tick, 6, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::TIME_TICK);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.timestamp, 1'700'000'000'456);
    EXPECT_TRUE(is_journaled(OrderCommandType::TIME_TICK));
}

TEST(Journal, AMoveOfASymbolKeepsTheSymbolAndTheShard) {
    OrderCommand move = header_fields(OrderCommandType::MOVE_SYMBOL);
    move.symbol = 301;
    move.size = 3;
    move.uid = 77; // not part of the command, so not kept
    Replayed back;
    ASSERT_TRUE(round_trip(move, 7, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::MOVE_SYMBOL);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.size, 3);
    EXPECT_EQ(back.cmd.uid, 0);
    EXPECT_TRUE(is_journaled(OrderCommandType::MOVE_SYMBOL));
}

TEST(Journal, MarkPricesAndLiquidationsKeepWhatTheCallerSent) {
    OrderCommand mark = header_fields(OrderCommandType::SET_MARK_PRICE);
    mark.symbol = 301;
    mark.price = 1'234;
    Replayed back;
    ASSERT_TRUE(round_trip(mark, 3, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::SET_MARK_PRICE);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.price, 1'234);

    OrderCommand liquidate = header_fields(OrderCommandType::LIQUIDATE);
    liquidate.uid = 77;
    liquidate.symbol = 301;
    liquidate.order_id = 9;
    liquidate.price = 950;
    liquidate.size = 5; // set by the risk stage, not the caller
    liquidate.action = OrderAction::BID; // likewise
    ASSERT_TRUE(round_trip(liquidate, 4, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::LIQUIDATE);
    EXPECT_EQ(back.cmd.uid, 77);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.order_id, 9);
    EXPECT_EQ(back.cmd.price, 950);
    EXPECT_EQ(back.cmd.size, 0);

    OrderCommand fund = header_fields(OrderCommandType::BALANCE_ADJUSTMENT);
    fund.uid = 0;
    fund.symbol = 15;
    fund.price = 500;
    fund.order_id = 1;
    fund.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::INSURANCE));
    ASSERT_TRUE(round_trip(fund, 5, back));
    EXPECT_EQ(to_code(back.cmd.order_type), to_code(BalanceAdjustmentType::INSURANCE));
}

TEST(Journal, FuturesCommandsKeepWhatTheCallerSent) {
    OrderCommand deleverage = header_fields(OrderCommandType::DELEVERAGE);
    deleverage.uid = 77;
    deleverage.symbol = 301;
    deleverage.order_id = 78; // the counterparty
    deleverage.price = 890; // set by the risk stage, not the caller
    deleverage.size = 5; // likewise
    deleverage.reserve_bid_price = -5; // likewise
    Replayed back;
    ASSERT_TRUE(round_trip(deleverage, 6, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::DELEVERAGE);
    EXPECT_EQ(back.cmd.uid, 77);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.order_id, 78);
    EXPECT_EQ(back.cmd.price, 0);
    EXPECT_EQ(back.cmd.size, 0);
    EXPECT_EQ(back.cmd.reserve_bid_price, 0);

    OrderCommand funding = header_fields(OrderCommandType::FUNDING);
    funding.symbol = 301;
    funding.price = -12'500; // a rate below zero
    funding.order_id = 42;
    ASSERT_TRUE(round_trip(funding, 7, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::FUNDING);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.price, -12'500);
    EXPECT_EQ(back.cmd.order_id, 42);

    OrderCommand settle = header_fields(OrderCommandType::SETTLE_SYMBOL);
    settle.symbol = 301;
    settle.price = 1'050;
    ASSERT_TRUE(round_trip(settle, 8, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::SETTLE_SYMBOL);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.price, 1'050);
}

TEST(Journal, AuctionCommandsKeepWhatTheCallerSent) {
    EXPECT_TRUE(is_journaled(OrderCommandType::UNCROSS));
    EXPECT_TRUE(is_journaled(OrderCommandType::SET_VOLATILITY_HALT));

    OrderCommand uncross = header_fields(OrderCommandType::UNCROSS);
    uncross.symbol = 241;
    uncross.size = to_code(SymbolStatus::AUCTION);
    uncross.price = 5; // not a field of an uncross
    Replayed back;
    ASSERT_TRUE(round_trip(uncross, 9, back));
    EXPECT_EQ(back.sequence, 9);
    EXPECT_EQ(back.cmd.command, OrderCommandType::UNCROSS);
    EXPECT_EQ(back.cmd.symbol, 241);
    EXPECT_EQ(back.cmd.size, to_code(SymbolStatus::AUCTION));
    EXPECT_EQ(back.cmd.price, 0);
    EXPECT_EQ(back.cmd.timestamp, uncross.timestamp);

    OrderCommand halt = header_fields(OrderCommandType::SET_VOLATILITY_HALT);
    halt.symbol = 241;
    halt.price = 150; // bps
    halt.size = 30'000'000'000; // the auction, ns
    halt.order_id = 60'000'000'000; // the reference interval, ns
    ASSERT_TRUE(round_trip(halt, 10, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::SET_VOLATILITY_HALT);
    EXPECT_EQ(back.cmd.symbol, 241);
    EXPECT_EQ(back.cmd.price, 150);
    EXPECT_EQ(back.cmd.size, 30'000'000'000);
    EXPECT_EQ(back.cmd.order_id, 60'000'000'000);

    OrderCommand status = header_fields(OrderCommandType::SET_SYMBOL_STATUS);
    status.symbol = 241;
    status.size = to_code(SymbolStatus::DELISTED);
    ASSERT_TRUE(round_trip(status, 11, back));
    EXPECT_EQ(back.cmd.size, to_code(SymbolStatus::DELISTED));
}

TEST(Journal, TheVersionReadIsTheFirstPublishedOne) {
    EXPECT_EQ(kJournalVersion, 1U);
    EXPECT_EQ(kOldestJournalVersion, 1U);
}

TEST(Journal, FundsCommandsKeepWhatTheCallerSent) {
    OrderCommand hold = header_fields(OrderCommandType::WITHDRAW_HOLD);
    hold.uid = 77;
    hold.symbol = 15; // the currency
    hold.order_id = 9; // the withdrawal id
    hold.price = 2'500; // the amount
    hold.size = 7'500; // the balance after, by R1
    hold.reserve_bid_price = 2'500; // the holds after, by R1
    Replayed back;
    ASSERT_TRUE(round_trip(hold, 9, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::WITHDRAW_HOLD);
    EXPECT_EQ(back.cmd.uid, 77);
    EXPECT_EQ(back.cmd.symbol, 15);
    EXPECT_EQ(back.cmd.order_id, 9);
    EXPECT_EQ(back.cmd.price, 2'500);
    EXPECT_EQ(back.cmd.size, 0);
    EXPECT_EQ(back.cmd.reserve_bid_price, 0);
    EXPECT_EQ(back.cmd.timestamp, hold.timestamp);

    for (const OrderCommandType type :
         {OrderCommandType::WITHDRAW_SETTLE, OrderCommandType::WITHDRAW_CANCEL}) {
        OrderCommand end = header_fields(type);
        end.uid = 77;
        end.order_id = 9;
        end.symbol = 15; // by R1
        end.price = 2'500; // by R1
        end.size = 7'500; // by R1
        ASSERT_TRUE(round_trip(end, 10, back));
        EXPECT_EQ(back.cmd.command, type);
        EXPECT_EQ(back.cmd.uid, 77);
        EXPECT_EQ(back.cmd.order_id, 9);
        EXPECT_EQ(back.cmd.symbol, 0);
        EXPECT_EQ(back.cmd.price, 0);
        EXPECT_EQ(back.cmd.size, 0);
    }
}

std::vector<std::byte> frame_of(std::size_t count, std::int64_t first_sequence = 0) {
    JournalWriter writer{{.compress_threshold = 1U << 20}};
    for (std::size_t i = 0; i < count; ++i) {
        OrderCommand cmd = header_fields(OrderCommandType::PLACE_ORDER);
        cmd.uid = 7;
        cmd.symbol = 240;
        cmd.order_id = first_sequence + static_cast<std::int64_t>(i);
        cmd.price = 1'000;
        cmd.size = 1;
        writer.append(cmd, first_sequence + static_cast<std::int64_t>(i));
    }
    const std::span<const std::byte> frame = writer.take_block();
    return std::vector<std::byte>{frame.begin(), frame.end()};
}

std::uint32_t word_at(std::span<const std::byte> bytes, std::size_t at) {
    std::uint32_t value = 0;
    for (std::size_t i = 0; i < 4; ++i) {
        value = (value << 8) | static_cast<std::uint32_t>(bytes[at + i]);
    }
    return value;
}

void put_word(std::vector<std::byte>& bytes, std::size_t at, std::uint32_t value) {
    for (std::size_t i = 0; i < 4; ++i) {
        bytes[at + i] = static_cast<std::byte>((value >> (24 - 8 * i)) & 0xFFU);
    }
}

struct Read {
    JournalEnd end = JournalEnd::CLEAN;
    std::vector<std::int64_t> sequences;
};

Read read_frames(std::span<const std::byte> data) {
    Read out;
    out.end = read_journal(data, [&out](const OrderCommand&, std::int64_t sequence) {
        out.sequences.push_back(sequence);
    });
    return out;
}

TEST(Crc32, MatchesTheStandardCheckValue) {
    const std::string_view text = "123456789";
    const std::span<const std::byte> bytes{reinterpret_cast<const std::byte*>(text.data()),
                                           text.size()};
    EXPECT_EQ(crc32(bytes), 0xCBF4'3926U);
    EXPECT_EQ(crc32({}), 0U);
    EXPECT_EQ(crc32(bytes.subspan(4), crc32(bytes.first(4))), 0xCBF4'3926U)
        << "a checksum continued from a prefix is the checksum of the whole";
}

TEST(Crc32, EightAtATimeIsTheSameChecksum) {
    std::vector<std::byte> data(1'100);
    std::uint32_t state = 0x1234'5678U;
    for (std::byte& b : data) {
        state = state * 1'664'525U + 1'013'904'223U;
        b = static_cast<std::byte>(state >> 24);
    }
    const std::span<const std::byte> all{data};
    for (std::size_t offset = 0; offset < 8; ++offset) {
        for (std::size_t length = 0; length + offset <= 80; ++length) {
            const auto part = all.subspan(offset, length);
            ASSERT_EQ(crc32(part), detail::crc32_bytewise(part)) << offset << " " << length;
            ASSERT_EQ(crc32(part, 0xDEAD'BEEFU), detail::crc32_bytewise(part, 0xDEAD'BEEFU));
        }
    }
    EXPECT_EQ(crc32(all), detail::crc32_bytewise(all));
    static_assert(crc32(std::span<const std::byte>{}) == 0U, "and still a constant expression");
}

TEST(JournalFrame, CarriesMagicVersionLengthAndBothChecksums) {
    const std::vector<std::byte> frame = frame_of(3);
    ASSERT_GT(frame.size(), kFrameHeaderBytes);
    const std::span<const std::byte> payload = std::span{frame}.subspan(kFrameHeaderBytes);

    EXPECT_EQ(word_at(frame, 0), 0x4543'4A01U) << "\"ECJ\" and version 1";
    EXPECT_EQ(word_at(frame, 4), payload.size());
    EXPECT_EQ(word_at(frame, 8), crc32(payload));
    EXPECT_EQ(word_at(frame, 12), crc32(std::span{frame}.first(12)));
}

TEST(JournalFrame, WholeFramesReadClean) {
    std::vector<std::byte> file = frame_of(3, 0);
    const std::vector<std::byte> second = frame_of(2, 3);
    file.insert(file.end(), second.begin(), second.end());

    const Read read = read_frames(file);
    EXPECT_EQ(read.end, JournalEnd::CLEAN);
    EXPECT_EQ(read.sequences, (std::vector<std::int64_t>{0, 1, 2, 3, 4}));
    EXPECT_EQ(read_frames({}).end, JournalEnd::CLEAN) << "an empty partition is a clean one";
}

TEST(JournalFrame, ALastFrameCutAnywhereIsATornTailAndGivesNothing) {
    const std::vector<std::byte> first = frame_of(3, 0);
    const std::vector<std::byte> second = frame_of(4, 3);

    for (std::size_t kept = 1; kept < second.size(); ++kept) {
        std::vector<std::byte> file = first;
        file.insert(file.end(), second.begin(), second.begin() + static_cast<std::ptrdiff_t>(kept));

        const Read read = read_frames(file);
        ASSERT_EQ(read.end, JournalEnd::TORN_TAIL) << "with " << kept << " bytes of the last frame";
        ASSERT_EQ(read.sequences, (std::vector<std::int64_t>{0, 1, 2}))
            << "with " << kept << " bytes of the last frame";
    }
}

TEST(JournalFrame, DamageBeforeTheLastFrameIsCorruptionWhereverItIs) {
    const std::vector<std::byte> first = frame_of(3, 0);
    const std::vector<std::byte> second = frame_of(4, 3);

    for (std::size_t at = 0; at < first.size(); ++at) {
        std::vector<std::byte> file = first;
        file.insert(file.end(), second.begin(), second.end());
        file[at] ^= std::byte{0x40};

        const Read read = read_frames(file);
        ASSERT_EQ(read.end, JournalEnd::CORRUPT) << "a flipped bit at byte " << at;
        ASSERT_TRUE(read.sequences.empty())
            << "records of a damaged frame were delivered, bit at byte " << at;
    }
}

TEST(JournalFrame, ADamagedLastPayloadIsNotDelivered) {
    const std::vector<std::byte> first = frame_of(3, 0);
    std::vector<std::byte> file = first;
    const std::vector<std::byte> second = frame_of(4, 3);
    file.insert(file.end(), second.begin(), second.end());
    file[file.size() - 5] ^= std::byte{0x01};

    const Read read = read_frames(file);
    EXPECT_EQ(read.end, JournalEnd::TORN_TAIL);
    EXPECT_EQ(read.sequences, (std::vector<std::int64_t>{0, 1, 2}));
}

TEST(JournalFrame, AZeroFilledTailIsATornTail) {
    std::vector<std::byte> file = frame_of(3, 0);
    file.insert(file.end(), 64, std::byte{0});

    const Read read = read_frames(file);
    EXPECT_EQ(read.end, JournalEnd::TORN_TAIL);
    EXPECT_EQ(read.sequences.size(), 3U);
}

TEST(JournalFrame, AnotherVersionIsNamedAsSuch) {
    for (const std::uint32_t tag :
         {0x4543'4A02U, 0x4543'4A03U, 0x4543'4A04U, 0x4543'4A05U, 0x4543'4A06U, 0x4543'4A07U,
          0x4543'4A08U, 0x4543'4A09U, 0x4543'4A0DU}) {
        std::vector<std::byte> frame = frame_of(2);
        put_word(frame, 0, tag);
        put_word(frame, 12, crc32(std::span<const std::byte>{frame}.first(12)));

        EXPECT_EQ(read_frames(frame).end, JournalEnd::WRONG_VERSION) << std::hex << tag;
    }
}

TEST(JournalFrame, AFileOfTheOldFormatIsRefused) {
    OrderCommand cmd = header_fields(OrderCommandType::ADD_USER);
    cmd.uid = 9;
    BytesWriter old;
    for (int i = 0; i < 4; ++i) {
        write_journal_record(old, cmd, i);
    }

    const Read read = read_frames(old.bytes());
    EXPECT_EQ(read.end, JournalEnd::CORRUPT);
    EXPECT_TRUE(read.sequences.empty());
}

TEST(JournalFrame, AFrameWhoseRecordsDoNotParseIsCorrupt) {
    std::vector<std::byte> frame = frame_of(1);
    frame[kFrameHeaderBytes] = std::byte{77};
    put_word(frame, 8, crc32(std::span<const std::byte>{frame}.subspan(kFrameHeaderBytes)));
    put_word(frame, 12, crc32(std::span<const std::byte>{frame}.first(12)));

    EXPECT_EQ(read_frames(frame).end, JournalEnd::CORRUPT);
}

TEST(Journal, ASymbolsStatusKeepsTheSymbolAndTheStatus) {
    OrderCommand status = header_fields(OrderCommandType::SET_SYMBOL_STATUS);
    status.symbol = 301;
    status.size = to_code(SymbolStatus::HALTED);
    status.uid = 77; // not part of the command, so not kept
    Replayed back;
    ASSERT_TRUE(round_trip(status, 8, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::SET_SYMBOL_STATUS);
    EXPECT_EQ(back.cmd.symbol, 301);
    EXPECT_EQ(back.cmd.size, to_code(SymbolStatus::HALTED));
    EXPECT_TRUE(is_journaled(OrderCommandType::SET_SYMBOL_STATUS));
}

TEST(Journal, AnAccountClassAndItsRulesKeepEveryField) {
    OrderCommand set = header_fields(OrderCommandType::SET_ACCOUNT_CLASS);
    set.uid = 4'001;
    set.size = 7;
    set.symbol = 301; // not part of the command, so not kept
    Replayed back;
    ASSERT_TRUE(round_trip(set, 9, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::SET_ACCOUNT_CLASS);
    EXPECT_EQ(back.cmd.uid, 4'001);
    EXPECT_EQ(back.cmd.size, 7);
    EXPECT_EQ(back.cmd.symbol, 0);

    OrderCommand rules = header_fields(OrderCommandType::SET_ACCOUNT_CLASS_RULES);
    rules.symbol = 7;
    rules.order_id = static_cast<std::int64_t>(0x8000'0000'0000'0021ULL); // groups 0, 5 and 63
    rules.size = 250;
    rules.price = 1'000;
    rules.reserve_bid_price = to_code(AccountMode::CLOSE_ONLY);
    ASSERT_TRUE(round_trip(rules, 10, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::SET_ACCOUNT_CLASS_RULES);
    EXPECT_EQ(back.cmd.symbol, 7);
    EXPECT_EQ(back.cmd.order_id, rules.order_id);
    EXPECT_EQ(back.cmd.size, 250);
    EXPECT_EQ(back.cmd.price, 1'000);
    EXPECT_EQ(back.cmd.reserve_bid_price, to_code(AccountMode::CLOSE_ONLY));
    EXPECT_TRUE(is_journaled(OrderCommandType::SET_ACCOUNT_CLASS));
    EXPECT_TRUE(is_journaled(OrderCommandType::SET_ACCOUNT_CLASS_RULES));
}

TEST(Journal, APostOnlyOrderAndAMarketOrderKeepWhatTheyAre) {
    OrderCommand post = header_fields(OrderCommandType::PLACE_ORDER);
    post.uid = 7;
    post.symbol = 240;
    post.price = 1'000;
    post.size = 50;
    post.post_only = true;
    Replayed back;
    ASSERT_TRUE(round_trip(post, 9, back));
    EXPECT_TRUE(back.cmd.post_only);
    EXPECT_EQ(back.cmd.order_type, OrderType::GTC);

    OrderCommand market = header_fields(OrderCommandType::PLACE_ORDER);
    market.uid = 7;
    market.symbol = 240;
    market.size = 50;
    market.reserve_bid_price = 1'200;
    market.action = OrderAction::BID;
    market.order_type = OrderType::MARKET;
    ASSERT_TRUE(round_trip(market, 10, back));
    EXPECT_EQ(back.cmd.order_type, OrderType::MARKET);
    EXPECT_EQ(back.cmd.price, 0);
    EXPECT_FALSE(back.cmd.post_only);
}

TEST(Journal, AnOrdersOwnStpIsKeptAndCostsAByteOnlyWhenSet) {
    OrderCommand plain = header_fields(OrderCommandType::PLACE_ORDER);
    plain.uid = 7;
    plain.symbol = 240;
    plain.price = 1'000;
    plain.size = 50;
    BytesWriter plain_out;
    write_journal_record(plain_out, plain, 1);

    for (const auto& entry : EnumTraits<SelfTradePrevention>::entries) {
        for (const bool post_only : {false, true}) {
            OrderCommand cmd = plain;
            cmd.stp = entry.value;
            cmd.post_only = post_only;
            cmd.display_size = post_only ? 5 : 0;
            cmd.expire_time = post_only ? 900 : 0;
            Replayed back;
            ASSERT_TRUE(round_trip(cmd, 11, back)) << entry.name;
            EXPECT_EQ(back.cmd.stp, entry.value) << entry.name;
            EXPECT_EQ(back.cmd.post_only, post_only) << entry.name;
            EXPECT_EQ(back.cmd.display_size, cmd.display_size) << entry.name;
            EXPECT_EQ(back.cmd.expire_time, cmd.expire_time) << entry.name;

            if (!post_only) {
                BytesWriter out;
                write_journal_record(out, cmd, 1);
                const std::size_t extra = entry.value == SelfTradePrevention::VENUE ? 0 : 1;
                EXPECT_EQ(out.bytes().size(), plain_out.bytes().size() + extra) << entry.name;
            }
        }
    }
}

/// Close only, 25% off the fees: the mode in the low byte, the discount above it.
constexpr std::int64_t kDiscountedClassWord = 1 | (2'500 << 8);

TEST(Journal, AnOrdersFlagsShareTheInstructionsByteAndCostItOnlyWhenSet) {
    OrderCommand plain = header_fields(OrderCommandType::PLACE_ORDER);
    plain.uid = 7;
    plain.symbol = 240;
    plain.price = 1'000;
    plain.size = 50;
    BytesWriter plain_out;
    write_journal_record(plain_out, plain, 1);

    for (std::uint8_t flags = 1; flags <= order_flags::kKnown; ++flags) {
        for (const bool post_only : {false, true}) {
            OrderCommand cmd = plain;
            cmd.order_flags = flags;
            cmd.post_only = post_only;
            cmd.stp = post_only ? SelfTradePrevention::CANCEL_BOTH : SelfTradePrevention::VENUE;
            Replayed back;
            ASSERT_TRUE(round_trip(cmd, 12, back)) << int{flags};
            EXPECT_EQ(back.cmd.order_flags, flags);
            EXPECT_EQ(back.cmd.post_only, post_only) << int{flags};
            EXPECT_EQ(back.cmd.stp, cmd.stp) << int{flags};

            BytesWriter out;
            write_journal_record(out, cmd, 1);
            EXPECT_EQ(out.bytes().size(), plain_out.bytes().size() + 1) << "one byte for all";
        }
    }
    Replayed back;
    ASSERT_TRUE(round_trip(plain, 13, back));
    EXPECT_EQ(back.cmd.order_flags, 0);
}

TEST(Journal, AnEndOfDayKeepsItsSymbolAndItsScope) {
    EXPECT_TRUE(is_journaled(OrderCommandType::END_OF_DAY));
    for (const std::int64_t every : {0, 1}) {
        OrderCommand cmd = header_fields(OrderCommandType::END_OF_DAY);
        cmd.symbol = 241;
        cmd.size = every;
        Replayed back;
        ASSERT_TRUE(round_trip(cmd, 14, back));
        EXPECT_EQ(back.cmd.command, OrderCommandType::END_OF_DAY);
        EXPECT_EQ(back.cmd.symbol, 241);
        EXPECT_EQ(back.cmd.size, every);
        EXPECT_EQ(back.sequence, 14);
    }
}

TEST(Journal, AClassRulesWordCarriesItsFeeDiscount) {
    OrderCommand cmd = header_fields(OrderCommandType::SET_ACCOUNT_CLASS_RULES);
    cmd.symbol = 3;
    cmd.reserve_bid_price = kDiscountedClassWord;
    Replayed back;
    ASSERT_TRUE(round_trip(cmd, 15, back));
    EXPECT_EQ(back.cmd.reserve_bid_price, kDiscountedClassWord);
}

TEST(Journal, AnIncreaseAndAReplaceKeepWhatR1HeldBy) {
    for (const OrderCommandType type :
         {OrderCommandType::INCREASE_ORDER, OrderCommandType::REPLACE_ORDER}) {
        OrderCommand change = header_fields(type);
        change.uid = 7;
        change.symbol = 240;
        change.order_id = 55;
        change.price = type == OrderCommandType::REPLACE_ORDER ? 1'010 : 0;
        change.size = type == OrderCommandType::REPLACE_ORDER ? -3 : 4;
        change.reserve_bid_price = 1'100;
        change.action = OrderAction::BID;
        Replayed back;
        ASSERT_TRUE(round_trip(change, 11, back));
        EXPECT_EQ(back.cmd.command, type);
        EXPECT_EQ(back.cmd.uid, 7);
        EXPECT_EQ(back.cmd.symbol, 240);
        EXPECT_EQ(back.cmd.order_id, 55);
        EXPECT_EQ(back.cmd.price, change.price);
        EXPECT_EQ(back.cmd.size, change.size);
        EXPECT_EQ(back.cmd.reserve_bid_price, 1'100);
        EXPECT_EQ(back.cmd.action, OrderAction::BID);
        EXPECT_TRUE(is_journaled(type));
    }
}

TEST(Journal, CancelsByAccountAndBySymbolKeepWhatTheyName) {
    OrderCommand account = header_fields(OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    account.uid = 77;
    Replayed back;
    ASSERT_TRUE(round_trip(account, 12, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(back.cmd.uid, 77);

    OrderCommand symbol = header_fields(OrderCommandType::CANCEL_SYMBOL_ORDERS);
    symbol.symbol = 301;
    ASSERT_TRUE(round_trip(symbol, 13, back));
    EXPECT_EQ(back.cmd.command, OrderCommandType::CANCEL_SYMBOL_ORDERS);
    EXPECT_EQ(back.cmd.symbol, 301);
}

} // namespace
} // namespace oeme::core
