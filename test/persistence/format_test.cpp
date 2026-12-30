// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/common/bytes.hpp"
#include "oeme/core/common/crc32.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "persistence/persistence_support.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <fstream>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

using namespace persistence_testing;

const std::filesystem::path kFormats{OEME_FORMAT_DATA};
constexpr std::int64_t kSnapshotId = 1;

std::string current_folder() {
    return "journal-v" + std::to_string(kJournalVersion) + "-snapshot-v"
           + std::to_string(kSnapshotFormatVersion);
}

std::string hex(std::uint64_t value) {
    char text[17];
    std::snprintf(text, sizeof(text), "%016llx", static_cast<unsigned long long>(value));
    return text;
}

constexpr const char* kMarginMarker = "margin";

ExchangeCoreConfig core_config(bool margin) {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = margin;
    return config;
}

PipelineConfig pipeline_config() {
    return PipelineConfig{.ring_buffer_size = 1'024,
                          .matching_shards = 2,
                          .risk_shards = 1,
                          .journaling_enabled = true,
                          .group_commit = true,
                          .journal_compressors = 1,
                          .msgs_in_group_limit = 64};
}

constexpr std::int32_t kFutures = 900;
constexpr std::int32_t kDated = 901;

CoreSymbolSpecification futures_symbol(std::int32_t id) {
    return CoreSymbolSpecification{.base_scale_k = 1,
                                   .quote_scale_k = 1,
                                   .margin_buy = 10,
                                   .margin_sell = 10,
                                   .symbol_id = id,
                                   .base_currency = kXbt,
                                   .quote_currency = kUsd,
                                   .type = SymbolType::FUTURES_CONTRACT,
                                   .maintenance_margin_bps = 5'000,
                                   .initial_margin_bps = 1'000,
                                   .liquidation_fee_bps = 100,
                                   .expiry_time = 1'800'000'000'000};
}

OrderCommand futures_command(OrderCommandType type, std::int32_t symbol, std::int64_t price) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.symbol = symbol;
    cmd.price = price;
    cmd.timestamp = 1'700'000'100'000;
    return cmd;
}

OrderCommand futures_order(std::int64_t id,
                           std::int64_t uid,
                           OrderAction action,
                           std::int64_t price,
                           std::int64_t size,
                           std::int32_t symbol = kFutures) {
    OrderCommand cmd = futures_command(OrderCommandType::PLACE_ORDER, symbol, price);
    cmd.order_id = id;
    cmd.uid = uid;
    cmd.action = action;
    cmd.size = size;
    cmd.order_type = OrderType::GTC;
    return cmd;
}

std::vector<OrderCommand> futures_before_snapshot() {
    OrderCommand funding = futures_command(OrderCommandType::FUNDING, kFutures, 1'000'000);
    funding.order_id = 1;
    return {futures_command(OrderCommandType::SET_MARK_PRICE, kFutures, 1'000),
            futures_order(900'001, kFirstUid, OrderAction::ASK, 1'000, 10),
            futures_order(900'002, kFirstUid + 1, OrderAction::BID, 1'000, 10),
            futures_order(900'003, kFirstUid + 2, OrderAction::ASK, 1'100, 5), funding};
}

std::vector<OrderCommand> futures_after_snapshot() {
    std::vector<OrderCommand> stream;
    AddSymbolsCommand add;
    add.symbols = {futures_symbol(kDated)};
    const std::vector<std::int64_t> words = pack_payload(serialize(add));
    for (const BinaryFrame& frame : split_into_frames(words)) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = 901;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];
        stream.push_back(cmd);
    }
    OrderCommand funding = futures_command(OrderCommandType::FUNDING, kFutures, -500'000);
    funding.order_id = 2;
    stream.push_back(funding);
    OrderCommand deleverage = futures_command(OrderCommandType::DELEVERAGE, kFutures, 0);
    deleverage.uid = kFirstUid + 1;
    deleverage.order_id = kFirstUid;
    stream.push_back(deleverage);
    stream.push_back(futures_command(OrderCommandType::SET_MARK_PRICE, kDated, 2'000));
    stream.push_back(futures_order(900'004, kFirstUid + 3, OrderAction::BID, 1'990, 2, kDated));
    stream.push_back(futures_command(OrderCommandType::SETTLE_SYMBOL, kFutures, 1'050));
    return stream;
}

constexpr std::int32_t kAuctioned = 903;

CoreSymbolSpecification auctioned_symbol() {
    CoreSymbolSpecification spec = symbol_at(0);
    spec.symbol_id = kAuctioned;
    return spec;
}

OrderCommand auctioned_order(std::int64_t id,
                             std::int64_t uid,
                             OrderAction action,
                             std::int64_t price,
                             std::int64_t size) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.symbol = kAuctioned;
    cmd.order_id = id;
    cmd.uid = uid;
    cmd.action = action;
    cmd.price = price;
    cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
    cmd.size = size;
    cmd.order_type = OrderType::GTC;
    cmd.timestamp = 1'700'000'200'000 + id;
    return cmd;
}

OrderCommand auctioned_command(OrderCommandType type, std::int64_t size) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.symbol = kAuctioned;
    cmd.size = size;
    cmd.timestamp = 1'700'000'200'000;
    return cmd;
}

std::vector<OrderCommand> auction_before_snapshot() {
    OrderCommand halt = auctioned_command(OrderCommandType::SET_VOLATILITY_HALT, 1'000'000'000);
    halt.price = 200;
    halt.order_id = 60'000'000'000;
    return {halt,
            auctioned_order(903'001, kFirstUid, OrderAction::ASK, 1'000, 2),
            auctioned_order(903'002, kFirstUid + 1, OrderAction::BID, 1'000, 2),
            auctioned_command(OrderCommandType::SET_SYMBOL_STATUS, to_code(SymbolStatus::AUCTION)),
            auctioned_order(903'003, kFirstUid, OrderAction::ASK, 990, 5),
            auctioned_order(903'004, kFirstUid + 1, OrderAction::BID, 1'010, 3),
            auctioned_order(903'005, kFirstUid + 2, OrderAction::BID, 1'005, 4)};
}

std::vector<OrderCommand> auction_after_snapshot() {
    return {auctioned_command(OrderCommandType::UNCROSS, to_code(SymbolStatus::TRADING)),
            auctioned_order(903'006, kFirstUid + 3, OrderAction::BID, 1'005, 1)};
}

constexpr std::int64_t kWithdrawer = kFirstUid + kUsers - 1;

OrderCommand funds_command(OrderCommandType type, std::int64_t id, std::int64_t amount) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = kWithdrawer;
    cmd.symbol = kUsd;
    cmd.order_id = id;
    cmd.price = amount;
    cmd.timestamp = 1'700'000'200'000;
    return cmd;
}

std::vector<OrderCommand> funds_before_snapshot() {
    return {funds_command(OrderCommandType::WITHDRAW_HOLD, 1, 1'000),
            funds_command(OrderCommandType::WITHDRAW_HOLD, 2, 2'000),
            funds_command(OrderCommandType::WITHDRAW_SETTLE, 1, 0)};
}

std::vector<OrderCommand> funds_after_snapshot() {
    return {funds_command(OrderCommandType::WITHDRAW_CANCEL, 2, 0),
            funds_command(OrderCommandType::WITHDRAW_HOLD, 2, 5),
            funds_command(OrderCommandType::WITHDRAW_HOLD, 3, 3'000)};
}

std::vector<OrderCommand> operated_after_snapshot() {
    OrderCommand adjustment = funds_command(OrderCommandType::BALANCE_ADJUSTMENT, 1'000, 500);
    adjustment.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    set_command_operator(adjustment, 7);
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = kFirstUid + kUsers;
    add.timestamp = 1'700'000'300'000;
    set_command_operator(add, 4'294'967'295U);
    return {adjustment, add};
}

std::uint64_t write_formats(const std::filesystem::path& folder) {
    FileSnapshotStorage storage{folder, "golden"};
    EXPECT_TRUE(storage.start_journal(0));
    auto core = std::make_unique<PipelinedExchangeCore>(core_config(true), pipeline_config());
    core->set_storage(storage);
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_EQ(core->add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }
    EXPECT_EQ(core->add_symbol(futures_symbol(kFutures)), CommandResultCode::SUCCESS);
    EXPECT_EQ(core->add_symbol(auctioned_symbol()), CommandResultCode::SUCCESS);
    std::ofstream{folder / kMarginMarker} << "1\n";
    core->start();
    run(*core, setup_stream());
    run(*core, trading_stream(0x601D, 200, 1));
    run(*core, funds_before_snapshot());
    run(*core, futures_before_snapshot());
    run(*core, auction_before_snapshot());
    const auto futures_positions = [&core](std::int64_t uid) {
        const std::optional<SingleUserReport> report = core->single_user_report(uid);
        if (!report.has_value()) {
            return std::size_t{0};
        }
        return static_cast<std::size_t>(std::ranges::count_if(
            report->positions, [](const SymbolPositionRecord& p) { return p.symbol == kFutures; }));
    };
    EXPECT_EQ(futures_positions(kFirstUid + 1), 1U) << "the snapshot holds a futures position";
    if (const OrderBook* book = core->book(kAuctioned); book != nullptr) {
        EXPECT_EQ(book->status(), SymbolStatus::AUCTION);
        EXPECT_GT(book->clearing_point().volume, 0) << "the snapshot's book crosses";
    } else {
        ADD_FAILURE() << "no auctioned book";
    }
    EXPECT_EQ(core->snapshot(kSnapshotId, 1), CommandResultCode::SUCCESS);
    run(*core, trading_stream(0x6011, 100, 100'000));
    run(*core, futures_after_snapshot());
    run(*core, auction_after_snapshot());
    run(*core, funds_after_snapshot());
    run(*core, operated_after_snapshot());
    const std::optional<SingleUserReport> withdrawer = core->single_user_report(kWithdrawer);
    EXPECT_TRUE(withdrawer.has_value() && withdrawer->withdrawals.size() == 1U)
        << "the state holds a withdrawal";
    if (const OrderBook* book = core->book(kAuctioned); book != nullptr) {
        EXPECT_EQ(book->status(), SymbolStatus::TRADING) << "uncrossed";
    }
    EXPECT_NE(core->book(kDated), nullptr) << "ADD_SYMBOLS with the futures fields";
    EXPECT_EQ(futures_positions(kFirstUid + 1), 0U) << "settled";
    const std::optional<StateHashReport> report = core->state_hash_report();
    core->stop();
    std::vector<std::uint32_t> operators;
    const std::optional<std::vector<std::byte>> journal = storage.read_journal(kSnapshotId);
    EXPECT_TRUE(journal.has_value());
    if (journal.has_value()) {
        EXPECT_EQ(read_journal(*journal,
                               [&operators](const OrderCommand& cmd, std::int64_t) {
                                   if (command_operator(cmd) != 0) {
                                       operators.push_back(command_operator(cmd));
                                   }
                               }),
                  JournalEnd::CLEAN);
    }
    EXPECT_EQ(operators, (std::vector<std::uint32_t>{7, 4'294'967'295U}));
    return report.has_value() ? report->combined() : 0;
}

TEST(Formats, EveryKeptVersionLoadsIntoTheStateItWasWrittenWith) {
    std::size_t folders = 0;
    for (const auto& entry : std::filesystem::directory_iterator{kFormats}) {
        if (!entry.is_directory()) {
            continue;
        }
        ++folders;
        SCOPED_TRACE(entry.path().filename().string());
        std::ifstream expected_file{entry.path() / "state_hash"};
        std::string expected;
        expected_file >> expected;
        ASSERT_FALSE(expected.empty());
        const test::TempFolder copy{"formats"};
        std::filesystem::copy(entry.path(), copy.path(), std::filesystem::copy_options::recursive);
        FileSnapshotStorage storage{copy.path(), "golden"};
        const bool margin = std::filesystem::exists(entry.path() / kMarginMarker);
        auto core = std::make_unique<PipelinedExchangeCore>(core_config(margin), pipeline_config());
        core->set_storage(storage);
        ASSERT_TRUE(core->recover(kSnapshotId)) << "the files are not read";
        core->start();
        const std::optional<StateHashReport> report = core->state_hash_report();
        core->stop();
        ASSERT_TRUE(report.has_value());
        EXPECT_EQ(hex(report->combined()), expected);
    }
    EXPECT_GT(folders, 0U);
}

TEST(Formats, TheCurrentVersionsHaveAFolder) {
    EXPECT_TRUE(std::filesystem::is_directory(kFormats / current_folder()))
        << "a format version changed: write its folder with OEME_WRITE_FORMATS=1 and keep the "
           "previous one, which this version must still read";
}

TEST(Formats, AVersionBeyondTheReadableOnesIsRefused) {
    const test::TempFolder folder{"formats-new"};
    write_formats(folder.path());
    FileSnapshotStorage storage{folder.path(), "golden"};
    std::optional<std::vector<std::byte>> journal = storage.read_journal(kSnapshotId);
    ASSERT_TRUE(journal.has_value());
    ASSERT_GE(journal->size(), kFrameHeaderBytes);
    // The tag is big-endian, its version the low byte; the header's checksum is made again.
    const auto with_version = [&](std::uint32_t version) {
        std::vector<std::byte> bytes = *journal;
        bytes[3] = static_cast<std::byte>(version);
        const std::uint32_t crc = crc32(std::span{bytes}.first(kFrameHeaderBytes - 4));
        for (std::size_t i = 0; i < 4; ++i) {
            bytes[kFrameHeaderBytes - 4 + i] = static_cast<std::byte>(crc >> (24 - 8 * i));
        }
        return read_journal(bytes, [](const OrderCommand&, std::int64_t) {});
    };
    EXPECT_EQ(with_version(kJournalVersion), JournalEnd::CLEAN);
    EXPECT_EQ(with_version(kOldestJournalVersion - 1), JournalEnd::WRONG_VERSION);
    EXPECT_EQ(with_version(kJournalVersion + 1), JournalEnd::WRONG_VERSION);

    for (const std::int32_t version :
         {kOldestSnapshotFormatVersion - 1, kSnapshotFormatVersion, kSnapshotFormatVersion + 1}) {
        BytesWriter out;
        write_snapshot(out, SnapshotHeader{.version = version});
        BytesReader in{out.bytes()};
        SnapshotHeader read;
        EXPECT_EQ(read_snapshot(in, read), version == kSnapshotFormatVersion) << version;
    }
}

TEST(Formats, TheVersionsAreTheFirstPublishedOnesAndVersion0IsRefused) {
    EXPECT_EQ(kSnapshotFormatVersion, 1);
    EXPECT_EQ(kOldestSnapshotFormatVersion, 1);
    BytesWriter out;
    write_snapshot(out, SnapshotHeader{.version = 0});
    BytesReader in{out.bytes()};
    SnapshotHeader read;
    EXPECT_FALSE(read_snapshot(in, read));
}

// Run with OEME_WRITE_FORMATS=1 after a version bump: writes the current version's folder.
TEST(Formats, WriteTheCurrentVersionsFolder) {
    if (std::getenv("OEME_WRITE_FORMATS") == nullptr) {
        GTEST_SKIP() << "OEME_WRITE_FORMATS is not set";
    }
    const std::filesystem::path folder = kFormats / current_folder();
    std::filesystem::remove_all(folder);
    std::filesystem::create_directories(folder);
    const std::uint64_t hash = write_formats(folder);
    std::ofstream{folder / "state_hash"} << hex(hash) << '\n';
}

} // namespace
} // namespace oeme::core
