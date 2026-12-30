// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kXbt = 11;

CoreSymbolSpecification spot(std::int32_t id) {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = id,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

class BinaryCommands : public ::testing::Test {
protected:
    ExchangeCore core;
    std::int32_t transfer_id = 0;

    C add_symbols(const std::vector<CoreSymbolSpecification>& symbols) {
        AddSymbolsCommand command;
        command.symbols = symbols;
        return core.submit_binary_command(serialize(command), ++transfer_id);
    }

    C add_accounts(const std::vector<AddAccountsCommand::Account>& accounts) {
        AddAccountsCommand command;
        command.accounts = accounts;
        return core.submit_binary_command(serialize(command), ++transfer_id);
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid, std::int32_t currency) const {
        const UserProfile* profile = core.users().find(uid);
        return profile == nullptr ? 0 : profile->balance(currency);
    }

    void expect_balance_identity() const {
        std::map<std::int32_t, std::int64_t> totals;
        core.users().for_each_profile([&](std::int64_t, const UserProfile& profile) {
            profile.for_each_account(
                [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        });
        core.risk().for_each_fee(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        core.users().for_each_adjustment(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        for (const auto& [currency, total] : totals) {
            EXPECT_EQ(total, 0) << "balance identity broken for currency " << currency;
        }
    }
};

TEST_F(BinaryCommands, AddSymbolsReachesBothEngines) {
    ASSERT_EQ(add_symbols({spot(241), spot(242)}), C::SUCCESS);

    ASSERT_NE(core.symbols().find(241), nullptr);
    ASSERT_NE(core.symbols().find(242), nullptr);
    EXPECT_NE(core.matching().book(241), nullptr);
    EXPECT_NE(core.matching().book(242), nullptr);
    EXPECT_EQ(core.symbols().size(), 2U);
    EXPECT_EQ(core.matching().symbol_count(), 2U);
}

TEST_F(BinaryCommands, ASymbolRegisteredThroughBinaryIsTradable) {
    ASSERT_EQ(add_symbols({spot(241)}), C::SUCCESS);
    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000'000}}},
                            {.uid = 2, .balances = {{kXbt, 1'000'000}}}}),
              C::SUCCESS);

    OrderCommand ask{};
    ask.command = OrderCommandType::PLACE_ORDER;
    ask.order_id = 1;
    ask.uid = 2;
    ask.symbol = 241;
    ask.action = OrderAction::ASK;
    ask.order_type = OrderType::GTC;
    ask.price = 100;
    ask.size = 5;
    core.process_service(ask);
    ASSERT_EQ(ask.result_code, C::SUCCESS);

    OrderCommand bid = ask;
    bid.order_id = 2;
    bid.uid = 1;
    bid.action = OrderAction::BID;
    bid.reserve_bid_price = 110;
    core.process_service(bid);
    ASSERT_EQ(bid.result_code, C::SUCCESS);

    EXPECT_EQ(balance(1, kXbt), 500) << "the trade settled, so both engines knew the symbol";
    expect_balance_identity();
}

TEST_F(BinaryCommands, ASecondRegistrationOfTheSameSymbolIsIgnored) {
    ASSERT_EQ(add_symbols({spot(241)}), C::SUCCESS);

    CoreSymbolSpecification changed = spot(241);
    changed.taker_fee = 999;
    EXPECT_EQ(add_symbols({changed}), C::SUCCESS)
        << "a duplicate registration is ignored, not an error";
    EXPECT_EQ(core.symbols().find(241)->taker_fee, 2) << "and the original stands";
}

TEST_F(BinaryCommands, AFuturesSymbolIsSkippedInBothEnginesWhileMarginIsOff) {
    CoreSymbolSpecification futures = spot(301);
    futures.type = SymbolType::FUTURES_CONTRACT;

    ASSERT_EQ(add_symbols({spot(241), futures}), C::SUCCESS)
        << "the transfer succeeds; the futures entry is skipped, not rejected";

    EXPECT_NE(core.symbols().find(241), nullptr);
    EXPECT_EQ(core.symbols().find(301), nullptr);
    EXPECT_EQ(core.matching().book(301), nullptr)
        << "skipped in step, so no book exists for a symbol the risk engine does not know";
}

TEST_F(BinaryCommands, AFuturesSymbolIsAcceptedWhenMarginIsOn) {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    ExchangeCore margin_core{config};

    CoreSymbolSpecification futures = spot(301);
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.quote_scale_k = 1;
    futures.margin_buy = 100;
    futures.margin_sell = 100;

    AddSymbolsCommand command;
    command.symbols = {futures};
    ASSERT_EQ(margin_core.submit_binary_command(serialize(command), 1), C::SUCCESS);

    EXPECT_NE(margin_core.symbols().find(301), nullptr);
    EXPECT_NE(margin_core.matching().book(301), nullptr);
}

TEST_F(BinaryCommands, ASymbolWithInconsistentFeesIsSkipped) {
    CoreSymbolSpecification broken = spot(242);
    broken.maker_fee = broken.taker_fee + 1;

    ASSERT_EQ(add_symbols({spot(241), broken}), C::SUCCESS);
    EXPECT_NE(core.symbols().find(241), nullptr);
    EXPECT_EQ(core.symbols().find(242), nullptr)
        << "such a symbol would refund a maker more than was ever held";
    EXPECT_EQ(core.matching().book(242), nullptr);
}

TEST_F(BinaryCommands, ALargeBatchSpansManyFrames) {
    std::vector<CoreSymbolSpecification> symbols;
    for (std::int32_t id = 1'000; id < 1'200; ++id) {
        symbols.push_back(spot(id));
    }

    ASSERT_EQ(add_symbols(symbols), C::SUCCESS);
    EXPECT_EQ(core.symbols().size(), 200U);
    EXPECT_EQ(core.matching().symbol_count(), 200U);
}

TEST_F(BinaryCommands, AddAccountsCreatesProfilesWithBalances) {
    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000}, {kXbt, 2'000}}},
                            {.uid = 2, .balances = {{kUsd, 3'000}}}}),
              C::SUCCESS);

    EXPECT_EQ(core.users().profile_count(), 2U);
    EXPECT_EQ(balance(1, kUsd), 1'000);
    EXPECT_EQ(balance(1, kXbt), 2'000);
    EXPECT_EQ(balance(2, kUsd), 3'000);
    EXPECT_EQ(core.users().find(1)->status(), UserStatus::ACTIVE);
}

TEST_F(BinaryCommands, AddAccountsKeepsTheIdentityClosed) {
    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000}, {kXbt, 2'000}}}}), C::SUCCESS);

    EXPECT_EQ(core.users().adjustments(kUsd), -1'000);
    EXPECT_EQ(core.users().adjustments(kXbt), -2'000);
    expect_balance_identity();
}

TEST_F(BinaryCommands, AnExistingUserIsSkippedEntirelyRatherThanMerged) {
    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000}}}}), C::SUCCESS);
    ASSERT_EQ(balance(1, kUsd), 1'000);

    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 5'000}, {kXbt, 7'000}}},
                            {.uid = 2, .balances = {{kUsd, 400}}}}),
              C::SUCCESS);

    EXPECT_EQ(balance(1, kUsd), 1'000) << "untouched, not increased";
    EXPECT_EQ(balance(1, kXbt), 0) << "and not extended with a new currency either";
    EXPECT_EQ(balance(2, kUsd), 400) << "while the new user is loaded normally";
    expect_balance_identity();
}

TEST_F(BinaryCommands, ALoadWithANegativeBalanceIsRefusedWholeAndMakesNoUser) {
    EXPECT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000}}},
                            {.uid = 2, .balances = {{kUsd, 300}, {kXbt, -5}}}}),
              C::BINARY_COMMAND_FAILED);
    EXPECT_EQ(core.users().profile_count(), 0U);
    EXPECT_EQ(core.users().find(1), nullptr);
    EXPECT_EQ(core.users().find(2), nullptr);
    EXPECT_EQ(core.users().adjustments(kUsd), 0);
    expect_balance_identity();

    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000}}},
                            {.uid = 2, .balances = {{kUsd, 300}, {kXbt, 0}}}}),
              C::SUCCESS);
    EXPECT_EQ(balance(1, kUsd), 1'000);
    EXPECT_EQ(balance(2, kUsd), 300);
    expect_balance_identity();
}

TEST_F(BinaryCommands, AddAccountsIgnoredByTheMatchingEngine) {
    ASSERT_EQ(add_accounts({{.uid = 1, .balances = {{kUsd, 1'000}}}}), C::SUCCESS);
    EXPECT_EQ(core.matching().symbol_count(), 0U) << "no books appear from an account load";
}

TEST_F(BinaryCommands, IntermediateFramesAreAcceptedAndTheLastSucceeds) {
    std::vector<CoreSymbolSpecification> symbols;
    for (std::int32_t id = 500; id < 540; ++id) {
        symbols.push_back(spot(id));
    }

    AddSymbolsCommand command;
    command.symbols = symbols;
    const std::vector<std::byte> payload = serialize(command);
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(payload));
    ASSERT_GT(frames.size(), 1U);

    std::vector<C> codes;
    for (const BinaryFrame& frame : frames) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = 77;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];
        core.process_service(cmd);
        codes.push_back(cmd.result_code);
    }

    for (std::size_t i = 0; i + 1 < codes.size(); ++i) {
        EXPECT_EQ(codes[i], C::ACCEPTED) << "frame " << i;
    }
    EXPECT_EQ(codes.back(), C::SUCCESS);
    EXPECT_EQ(core.symbols().size(), 40U);
}

TEST_F(BinaryCommands, AnUnknownClassCodeIsRefused) {
    BytesWriter writer;
    writer.write_i32(4'242);
    writer.write_i32(0);

    EXPECT_EQ(core.submit_binary_command(writer.bytes(), 1), C::BINARY_COMMAND_FAILED);
    EXPECT_EQ(core.symbols().size(), 0U);
}

TEST_F(BinaryCommands, ABodyThatDoesNotParseIsRefusedWhole) {
    BytesWriter writer;
    writer.write_i32(static_cast<std::int32_t>(BinaryCommandType::ADD_SYMBOLS));
    writer.write_i32(1'000);
    write_symbol_spec(writer, spot(241));

    EXPECT_EQ(core.submit_binary_command(writer.bytes(), 1), C::BINARY_COMMAND_FAILED);
    EXPECT_EQ(core.symbols().size(), 0U) << "nothing applied, not even the one that was there";
}

TEST_F(BinaryCommands, ATransferInFlightShowsInTheStateHash) {
    std::vector<CoreSymbolSpecification> symbols;
    for (std::int32_t id = 600; id < 640; ++id) {
        symbols.push_back(spot(id));
    }
    AddSymbolsCommand command;
    command.symbols = symbols;
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(serialize(command)));
    ASSERT_GT(frames.size(), 1U);

    const StateHash before = core.state_hash();

    OrderCommand cmd{};
    cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
    cmd.user_cookie = 5;
    cmd.symbol = 0;
    cmd.order_id = frames[0].words[0];
    cmd.price = frames[0].words[1];
    cmd.reserve_bid_price = frames[0].words[2];
    cmd.size = frames[0].words[3];
    cmd.uid = frames[0].words[4];
    core.process_service(cmd);

    EXPECT_NE(core.state_hash(), before)
        << "a half-arrived transfer is state a snapshot has to carry";
}

TEST(BinaryCommandCodec, SymbolSpecificationRoundTrips) {
    const CoreSymbolSpecification original = spot(241);

    BytesWriter writer;
    write_symbol_spec(writer, original);
    BytesReader reader{writer.bytes()};
    const auto restored = read_symbol_spec(reader);

    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(*restored, original);
    EXPECT_TRUE(reader.exhausted()) << "the record is exactly as long as it claims";
}

TEST(BinaryCommandCodec, AnUnknownSymbolTypeIsRefused) {
    BytesWriter writer;
    writer.write_i32(241);
    writer.write_i8(9);
    for (int i = 0; i < 2; ++i) {
        writer.write_i32(0);
    }
    for (int i = 0; i < 6; ++i) {
        writer.write_i64(0);
    }
    writer.write_i32(0);

    BytesReader reader{writer.bytes()};
    EXPECT_FALSE(read_symbol_spec(reader).has_value());
}

TEST(BinaryCommandCodec, AMaintenanceMarginTravelsAndIsBounded) {
    CoreSymbolSpecification original = spot(241);
    original.maintenance_margin_bps = 2'500;
    BytesWriter writer;
    write_symbol_spec(writer, original);
    BytesReader reader{writer.bytes()};
    const auto restored = read_symbol_spec(reader);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->maintenance_margin_bps, 2'500);

    for (const std::int32_t bps : {-1, 10'001, 70'536}) {
        BytesWriter bad;
        write_symbol_spec(bad, spot(241));
        std::vector<std::byte> bytes{bad.bytes().begin(), bad.bytes().end()};
        // The seven rules (48 bytes) and the group byte follow the rate.
        BytesWriter rate;
        rate.write_i32(bps);
        std::copy(rate.bytes().begin(), rate.bytes().end(), bytes.end() - 53);
        BytesReader in{bytes};
        EXPECT_FALSE(read_symbol_spec(in).has_value()) << bps;
    }
}

TEST(BinaryCommandCodec, TheFuturesFieldsTravelAfterTheRecordsAndOnlyWhenSet) {
    CoreSymbolSpecification plain = spot(241);
    CoreSymbolSpecification futures = spot(242);
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.initial_margin_bps = 1'000;
    futures.liquidation_fee_bps = 50;
    futures.expiry_time = 1'700'000'000'000;
    AddSymbolsCommand command;
    command.symbols = {plain, futures};
    const auto decoded = decode_binary_command(serialize(command));
    ASSERT_TRUE(decoded.has_value());
    ASSERT_EQ(decoded->add_symbols.symbols.size(), 2U);
    EXPECT_EQ(decoded->add_symbols.symbols[0], plain);
    EXPECT_EQ(decoded->add_symbols.symbols[1], futures);

    AddSymbolsCommand old;
    old.symbols = {plain};
    std::vector<std::byte> bytes = serialize(old);
    const std::size_t without = bytes.size();
    command.symbols = {plain, futures};
    EXPECT_GT(serialize(command).size(), without + 2 * 16);
    bytes.resize(without + 8, std::byte{0});
    const auto padded = decode_binary_command(bytes);
    ASSERT_TRUE(padded.has_value());
    EXPECT_EQ(padded->add_symbols.symbols[0].initial_margin_bps, 0);

    // 70536 would read as 5000 if cut to 16 bits.
    for (const auto& [count, initial] : {std::pair{std::int32_t{1}, std::int32_t{1'000}},
                                         std::pair{std::int32_t{2}, std::int32_t{10'001}},
                                         std::pair{std::int32_t{2}, std::int32_t{-1}},
                                         std::pair{std::int32_t{2}, std::int32_t{70'536}}}) {
        AddSymbolsCommand two;
        two.symbols = {plain, plain};
        BytesWriter tail;
        tail.write_i32(count);
        for (std::int32_t i = 0; i < count; ++i) {
            tail.write_i32(initial);
            tail.write_i32(0);
            tail.write_i64(0);
        }
        std::vector<std::byte> bad = serialize(two);
        bad.insert(bad.end(), tail.bytes().begin(), tail.bytes().end());
        EXPECT_FALSE(decode_binary_command(bad).has_value()) << count << " " << initial;
    }
}

TEST(BinaryCommandCodec, TheFeeModesTravelAfterTheFuturesFieldsAndOnlyWhenSet) {
    CoreSymbolSpecification plain = spot(241);
    CoreSymbolSpecification bps = spot(242);
    bps.fee_mode = FeeMode::BPS;
    bps.taker_fee = 10;
    bps.maker_fee = -2;
    AddSymbolsCommand command;
    command.symbols = {plain, bps};
    const auto decoded = decode_binary_command(serialize(command));
    ASSERT_TRUE(decoded.has_value());
    ASSERT_EQ(decoded->add_symbols.symbols.size(), 2U);
    EXPECT_EQ(decoded->add_symbols.symbols[0], plain);
    EXPECT_EQ(decoded->add_symbols.symbols[1], bps);
    EXPECT_EQ(decoded->add_symbols.symbols[1].fee_mode, FeeMode::BPS);

    CoreSymbolSpecification futures = spot(243);
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.initial_margin_bps = 1'000;
    command.symbols = {plain, bps, futures};
    const auto both = decode_binary_command(serialize(command));
    ASSERT_TRUE(both.has_value());
    EXPECT_EQ(both->add_symbols.symbols[1].fee_mode, FeeMode::BPS);
    EXPECT_EQ(both->add_symbols.symbols[2].initial_margin_bps, 1'000);
    EXPECT_EQ(both->add_symbols.symbols[2].fee_mode, FeeMode::PER_LOT);

    AddSymbolsCommand old;
    old.symbols = {plain, plain};
    AddSymbolsCommand with_mode;
    with_mode.symbols = {plain, bps};
    EXPECT_EQ(serialize(with_mode).size(), serialize(old).size() + 4 + 4 + 2);

    for (const auto& [mode, taker] : {std::pair{std::int8_t{2}, std::int64_t{10}},
                                      std::pair{std::int8_t{1}, std::int64_t{10'001}}}) {
        AddSymbolsCommand two;
        CoreSymbolSpecification costly = plain;
        costly.taker_fee = taker;
        two.symbols = {plain, costly};
        BytesWriter tail;
        tail.write_i32(0);
        tail.write_i32(2);
        tail.write_i8(0);
        tail.write_i8(mode);
        std::vector<std::byte> bad = serialize(two);
        bad.insert(bad.end(), tail.bytes().begin(), tail.bytes().end());
        EXPECT_FALSE(decode_binary_command(bad).has_value()) << int{mode} << " " << taker;
    }
}

TEST_F(BinaryCommands, ASymbolWithFeesInBasisPointsIsRegisteredWithItsMode) {
    CoreSymbolSpecification bps = spot(250);
    bps.fee_mode = FeeMode::BPS;
    bps.taker_fee = 10;
    bps.maker_fee = 5;
    ASSERT_EQ(add_symbols({bps}), C::SUCCESS);
    const CoreSymbolSpecification* registered = core.symbols().find(250);
    ASSERT_NE(registered, nullptr);
    EXPECT_EQ(registered->fee_mode, FeeMode::BPS);
}

TEST(BinaryCommandCodec, AddAccountsRoundTripsThroughDecode) {
    AddAccountsCommand original;
    original.accounts = {{.uid = 7, .balances = {{15, 100}, {11, 200}}},
                         {.uid = 9, .balances = {}}};

    const auto decoded = decode_binary_command(serialize(original));
    ASSERT_TRUE(decoded.has_value());
    ASSERT_EQ(decoded->type, BinaryCommandType::ADD_ACCOUNTS);
    ASSERT_EQ(decoded->add_accounts.accounts.size(), 2U);
    EXPECT_EQ(decoded->add_accounts.accounts[0].uid, 7);
    EXPECT_EQ(decoded->add_accounts.accounts[0].balances.size(), 2U);
    EXPECT_EQ(decoded->add_accounts.accounts[1].uid, 9);
    EXPECT_TRUE(decoded->add_accounts.accounts[1].balances.empty())
        << "a user with no balances is legitimate";
}

TEST(BinaryCommandCodec, AnAccountLoadedWithACurrencyTwiceIsRefused) {
    AddAccountsCommand twice;
    twice.accounts = {{.uid = 7, .balances = {{15, 100}, {11, 200}, {15, 300}}}};
    EXPECT_FALSE(decode_binary_command(serialize(twice)).has_value());
    AddAccountsCommand two;
    two.accounts = {{.uid = 7, .balances = {{15, 100}}}, {.uid = 8, .balances = {{15, 100}}}};
    EXPECT_TRUE(decode_binary_command(serialize(two)).has_value());
}

TEST(BinaryCommandCodec, AnAccountLoadedWithANegativeBalanceIsRefused) {
    AddAccountsCommand debt;
    debt.accounts = {{.uid = 7, .balances = {{15, 100}}}, {.uid = 8, .balances = {{11, -1}}}};
    EXPECT_FALSE(decode_binary_command(serialize(debt)).has_value());
    AddAccountsCommand lowest;
    lowest.accounts = {{.uid = 7, .balances = {{15, std::numeric_limits<std::int64_t>::min()}}}};
    EXPECT_FALSE(decode_binary_command(serialize(lowest)).has_value());
    AddAccountsCommand zero;
    zero.accounts = {{.uid = 7, .balances = {{15, 0}, {11, 1}}}};
    EXPECT_TRUE(decode_binary_command(serialize(zero)).has_value());
}

TEST(BinaryCommandCodec, TradingRulesTravelAndNonsenseIsRefused) {
    CoreSymbolSpecification original = spot(241);
    original.max_order_size = 9;
    original.max_order_notional = 900;
    original.min_price = 3;
    original.max_price = 300;
    original.band_bps = 500;
    original.max_orders = 40;
    BytesWriter writer;
    write_symbol_spec(writer, original);
    BytesReader reader{writer.bytes()};
    const auto restored = read_symbol_spec(reader);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(*restored, original);

    CoreSymbolSpecification upside_down = original;
    upside_down.max_price = 2;
    BytesWriter bad;
    write_symbol_spec(bad, upside_down);
    BytesReader in{bad.bytes()};
    EXPECT_FALSE(read_symbol_spec(in).has_value());
}

} // namespace
} // namespace oeme::core
