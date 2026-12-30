// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/futures_desk.hpp"

#include "oeme/core/api/reports.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <thread>
#include <utility>

namespace oeme::app {
namespace {

using core::CommandResultCode;
using core::OrderAction;
using core::OrderCommand;
using core::OrderCommandType;

constexpr std::int32_t kSymbol = 501;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kBob = 700;
constexpr std::int64_t kCarol = 701;
constexpr std::int64_t kDan = 702;

core::CoreSymbolSpecification percent_symbol() {
    return core::CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .symbol_id = kSymbol,
        .base_currency = 11,
        .quote_currency = kUsd,
        .type = core::SymbolType::FUTURES_CONTRACT,
        .maintenance_margin_bps = 5'000,
        .initial_margin_bps = 1'000,
    };
}

core::CoreSymbolSpecification fixed_symbol() {
    core::CoreSymbolSpecification spec = percent_symbol();
    spec.margin_buy = 100;
    spec.margin_sell = 100;
    spec.initial_margin_bps = 0;
    return spec;
}

std::string text_of(std::FILE* file) {
    std::fflush(file);
    std::rewind(file);
    std::string text;
    char chunk[4'096];
    for (std::size_t got = 0; (got = std::fread(chunk, 1, sizeof chunk, file)) > 0;) {
        text.append(chunk, got);
    }
    return text;
}

std::size_t count_of(const std::string& text, const std::string& what) {
    std::size_t count = 0;
    for (std::size_t at = text.find(what); at != std::string::npos; at = text.find(what, at + 1)) {
        ++count;
    }
    return count;
}

core::ExchangeCoreConfig futures_config() {
    core::ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    config.matching.send_l2_for_every_command = true;
    return config;
}

class Desk : public ::testing::Test {
protected:
    core::PipelinedExchangeCore core{futures_config(), {.matching_shards = 1, .risk_shards = 2}};
    std::atomic<std::int64_t> now{1'000'000'000};
    std::unique_ptr<FuturesDesk> desk;
    std::atomic<FuturesDesk*> heard{nullptr};
    std::atomic<bool> deaf{false};
    core::CoreSymbolSpecification watched;
    std::int64_t order_id = 0;
    std::int64_t transaction = 0;

    void make(FuturesDeskConfig config, core::CoreSymbolSpecification spec = percent_symbol()) {
        ASSERT_EQ(core.add_symbol(spec), CommandResultCode::SUCCESS);
        watched = spec;
        desk = std::make_unique<FuturesDesk>(core, config, [this] { return now.load(); });
        desk->watch(spec);
        heard = desk.get();
        core.set_results_handler([this](const OrderCommand& cmd, const core::EventPoolView& pool) {
            FuturesDesk* to = heard.load();
            if (to != nullptr && !deaf.load()) {
                to->on_result(cmd, pool);
            }
        });
        desk->arm();
        core.start();
        OrderCommand off{};
        off.command = OrderCommandType::GROUPING_CONTROL;
        ASSERT_TRUE(core.await(core.submit_service(off)));
        for (const auto& [uid, amount] :
             {std::pair{kBob, std::int64_t{1'000'000}}, std::pair{kCarol, std::int64_t{1'100}}}) {
            OrderCommand add{};
            add.command = OrderCommandType::ADD_USER;
            add.uid = uid;
            run(add);
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = kUsd;
            deposit.price = amount;
            deposit.order_id = ++transaction;
            deposit.order_type = static_cast<core::OrderType>(
                core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
            run(deposit);
        }
    }

    void TearDown() override {
        if (desk != nullptr) {
            desk->stop();
        }
        core.stop();
        EXPECT_FALSE(core.failed());
    }

    void restart_desk(FuturesDeskConfig config) {
        desk->stop();
        auto next = std::make_unique<FuturesDesk>(core, config, [this] { return now.load(); });
        next->watch(watched);
        next->arm();
        heard = next.get();
        desk = std::move(next);
    }

    void open_account(std::int64_t uid, std::int64_t amount) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        run(add);
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kUsd;
        deposit.price = amount;
        deposit.order_id = ++transaction;
        deposit.order_type =
            static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
        run(deposit);
    }

    void run(OrderCommand cmd) {
        cmd.timestamp = now.load();
        EXPECT_TRUE(core.await(core.submit_service(cmd)));
    }

    void place(std::int64_t uid, OrderAction action, std::int64_t price, std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = ++order_id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = core::OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        run(cmd);
    }

    void mark(std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.symbol = kSymbol;
        cmd.price = price;
        run(cmd);
    }

    void round() {
        desk->round();
        ASSERT_TRUE(core.await(core.claimed()));
    }

    [[nodiscard]] std::int64_t open_volume(std::int64_t uid) {
        const auto report = core.single_user_report(uid);
        EXPECT_TRUE(report.has_value());
        for (const core::SymbolPositionRecord& position : report->positions) {
            if (position.symbol == kSymbol) {
                return position.open_volume;
            }
        }
        return 0;
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid) {
        const auto report = core.single_user_report(uid);
        EXPECT_TRUE(report.has_value());
        const auto found = report->balances.find(kUsd);
        return found == report->balances.end() ? 0 : found->second;
    }

    void carol_long() {
        mark(1'000);
        place(kBob, OrderAction::ASK, 1'000, 10);
        place(kCarol, OrderAction::BID, 1'000, 10);
        ASSERT_EQ(open_volume(kCarol), 10);
    }

    void carol_long_unmarked(std::int64_t last) {
        place(kBob, OrderAction::ASK, 1'000, 10);
        place(kCarol, OrderAction::BID, 1'000, 10);
        ASSERT_EQ(open_volume(kCarol), 10);
        open_account(kDan, 1'000'000);
        place(kBob, OrderAction::ASK, last, 1);
        place(kDan, OrderAction::BID, last, 1);
        ASSERT_EQ(open_volume(kDan), 1);
    }

    void expect_identity() {
        const auto total = core.total_balance_report();
        ASSERT_TRUE(total.has_value());
        EXPECT_TRUE(total->identity_holds());
    }
};

TEST_F(Desk, MarksFromTheMedianOfTheBookAndOnlyWhenItMoves) {
    ASSERT_NO_FATAL_FAILURE(make({}));
    mark(1'005);
    place(kBob, OrderAction::BID, 990, 1);
    place(kBob, OrderAction::ASK, 1'010, 1);
    round();
    EXPECT_EQ(desk->counters().marks, 1U) << "1000 against the operator's 1005";
    EXPECT_EQ(desk->mark(kSymbol), 1'000) << "the middle of two";
    round();
    EXPECT_EQ(desk->counters().marks, 1U) << "unchanged, not sent again";
    place(kCarol, OrderAction::BID, 1'010, 1);
    place(kBob, OrderAction::ASK, 1'030, 1);
    round();
    EXPECT_EQ(desk->counters().marks, 2U);
    EXPECT_EQ(desk->mark(kSymbol), 1'010) << "the median of three";
    EXPECT_EQ(desk->mark(kSymbol + 1), 0) << "not watched";
    EXPECT_EQ(desk->counters().rounds, 3U);
    expect_identity();
}

TEST_F(Desk, WithAnIndexFeederItLeavesTheMarksAlone) {
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false}));
    mark(1'005);
    place(kBob, OrderAction::BID, 990, 1);
    place(kBob, OrderAction::ASK, 1'010, 1);
    round();
    EXPECT_EQ(desk->counters().marks, 0U) << "the book says 1000, the feeder 1005";
}

TEST_F(Desk, LiquidatesABreachedAccountWithinTheBand) {
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false}));
    ASSERT_NO_FATAL_FAILURE(carol_long());
    place(kBob, OrderAction::BID, 940, 100);
    round();
    EXPECT_EQ(desk->counters().liquidations, 0U) << "at 1000 nobody is breached";
    mark(930);
    round();
    EXPECT_EQ(desk->counters().candidates, 1U);
    EXPECT_EQ(desk->counters().liquidations, 1U);
    EXPECT_EQ(open_volume(kCarol), 4);
    expect_identity();
}

TEST_F(Desk, ABandKeepsALiquidationOffAFarBid) {
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false, .liquidation_band_bps = 100}));
    ASSERT_NO_FATAL_FAILURE(carol_long());
    place(kBob, OrderAction::BID, 900, 100);
    mark(930);
    round();
    EXPECT_EQ(desk->counters().liquidations, 1U);
    EXPECT_EQ(open_volume(kCarol), 10) << "900 is more than 1% under 930";
}

TEST_F(Desk, ADeskThatStartsWithoutAMarkTakesTheCoresBeforeItsFirstLiquidation) {
    const FuturesDeskConfig config{.marks_from_book = false, .liquidation_band_bps = 100};
    ASSERT_NO_FATAL_FAILURE(make(config));
    ASSERT_NO_FATAL_FAILURE(carol_long());
    place(kBob, OrderAction::BID, 900, 100);
    mark(930);
    ASSERT_NO_FATAL_FAILURE(restart_desk(config));
    EXPECT_EQ(desk->mark(kSymbol), 0) << "a new desk has seen no SET_MARK_PRICE";
    round();
    EXPECT_EQ(desk->counters().seeded, 1U);
    EXPECT_EQ(desk->mark(kSymbol), 930) << "the core's mark";
    EXPECT_EQ(desk->counters().unpriced, 0U) << "known before the candidates were looked at";
    EXPECT_EQ(desk->counters().liquidations, 1U);
    EXPECT_EQ(open_volume(kCarol), 10) << "held to 1% under 930: Bob's bid at 900 is not taken";
    place(kBob, OrderAction::BID, 925, 100);
    round();
    EXPECT_EQ(desk->counters().seeded, 1U) << "a mark the desk knows is not taken again";
    EXPECT_EQ(desk->counters().liquidations, 2U);
    EXPECT_EQ(open_volume(kCarol), 4) << "925 is inside the band";
    EXPECT_NE(desk->metrics_text().find("\noeme_futures_marks_seeded_total 1\n"),
              std::string::npos);
    expect_identity();
}

TEST_F(Desk, AMarkTheDeskKnowsIsNotReplacedByTheReports) {
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false}));
    mark(930);
    ASSERT_EQ(desk->mark(kSymbol), 930);
    deaf = true;
    mark(950);
    deaf = false;
    round();
    EXPECT_EQ(desk->mark(kSymbol), 930) << "the core's 950 is not taken over a mark the desk has";
    EXPECT_EQ(desk->counters().seeded, 0U);
}

TEST_F(Desk, WithABandAndNoMarkNoLiquidationIsSentAndItIsCountedAndSaidOnce) {
    ASSERT_NO_FATAL_FAILURE(
        make({.marks_from_book = false, .liquidation_band_bps = 100}, fixed_symbol()));
    std::FILE* sink = std::tmpfile();
    ASSERT_NE(sink, nullptr);
    LifecycleLog log{"desk", sink};
    desk->set_log(&log);
    ASSERT_NO_FATAL_FAILURE(carol_long_unmarked(930));
    place(kBob, OrderAction::BID, 925, 100);
    round();
    EXPECT_EQ(desk->counters().candidates, 1U);
    EXPECT_EQ(desk->counters().liquidations, 0U) << "no LIQUIDATE without a mark";
    EXPECT_EQ(desk->counters().unpriced, 1U);
    EXPECT_EQ(desk->counters().seeded, 0U) << "the core has no mark to give";
    EXPECT_EQ(desk->mark(kSymbol), 0);
    EXPECT_EQ(open_volume(kCarol), 10);
    round();
    EXPECT_EQ(desk->counters().liquidations, 0U);
    EXPECT_EQ(desk->counters().unpriced, 2U) << "a candidate a round";
    EXPECT_EQ(open_volume(kCarol), 10);
    EXPECT_NE(desk->metrics_text().find("\noeme_futures_liquidations_unpriced_total 2\n"),
              std::string::npos);
    std::string text = text_of(sink);
    EXPECT_EQ(count_of(text, "\"event\":\"futures_liquidation_unpriced\""), 1U)
        << "said once, not each round: " << text;
    EXPECT_NE(text.find("\"event\":\"futures_liquidation_unpriced\",\"symbol\":501,"
                        "\"band_bps\":100}"),
              std::string::npos)
        << text;
    mark(930);
    round();
    EXPECT_EQ(desk->counters().liquidations, 1U);
    EXPECT_EQ(desk->counters().unpriced, 2U);
    EXPECT_EQ(open_volume(kCarol), 4) << "six lots at 925 leave her at opening margin";
    text = text_of(sink);
    EXPECT_EQ(count_of(text, "futures_liquidation_unpriced"), 1U) << text;
    desk->set_log(nullptr);
    std::fclose(sink);
    expect_identity();
}

TEST_F(Desk, AnUnpricedBankruptPositionIsNotDeleveragedForBeingSeenTwice) {
    ASSERT_NO_FATAL_FAILURE(
        make({.marks_from_book = false, .liquidation_band_bps = 100}, fixed_symbol()));
    ASSERT_NO_FATAL_FAILURE(carol_long_unmarked(850));
    round();
    EXPECT_EQ(desk->counters().unpriced, 1U);
    EXPECT_EQ(desk->counters().liquidations, 0U);
    EXPECT_EQ(desk->counters().deleverages, 0U);
    mark(850);
    round();
    EXPECT_EQ(desk->counters().liquidations, 1U);
    EXPECT_EQ(desk->counters().deleverages, 0U)
        << "the unpriced round was no liquidation that failed to close it";
    EXPECT_EQ(open_volume(kCarol), 10) << "no bids";
    round();
    EXPECT_EQ(desk->counters().deleverages, 1U) << "now seen again after a liquidation was tried";
    EXPECT_EQ(open_volume(kCarol), 0);
    expect_identity();
}

TEST_F(Desk, WithoutABandAMarklessLiquidationGoesAtAnyPrice) {
    ASSERT_NO_FATAL_FAILURE(
        make({.marks_from_book = false, .liquidation_band_bps = 0}, fixed_symbol()));
    ASSERT_NO_FATAL_FAILURE(carol_long_unmarked(930));
    place(kBob, OrderAction::BID, 500, 100);
    round();
    EXPECT_EQ(desk->counters().liquidations, 1U) << "sent, with a worst price of 0";
    EXPECT_EQ(desk->counters().unpriced, 0U);
    EXPECT_EQ(open_volume(kCarol), 10) << "the core refuses it without a mark (RISK_NO_MARK_PRICE)";
    mark(930);
    round();
    EXPECT_EQ(desk->counters().liquidations, 2U);
    EXPECT_EQ(open_volume(kCarol), 4) << "taken by the bid at 500, nearly half under the mark";
    expect_identity();
}

TEST_F(Desk, DeleveragesABankruptPositionNoLiquidationCanClose) {
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false}));
    ASSERT_NO_FATAL_FAILURE(carol_long());
    mark(850);
    round();
    EXPECT_EQ(desk->counters().liquidations, 1U);
    EXPECT_EQ(desk->counters().deleverages, 0U) << "a liquidation is tried first";
    EXPECT_EQ(open_volume(kCarol), 10);
    round();
    EXPECT_EQ(desk->counters().deleverages, 1U) << "seen again unchanged: against Bob's short";
    EXPECT_EQ(open_volume(kCarol), 0);
    EXPECT_EQ(open_volume(kBob), 0);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(balance(kBob), 1'000'000 + 1'100);
    expect_identity();
}

TEST_F(Desk, FundsAtEachIntervalFromThePremiumOverTheIndexClampedToTheCap) {
    ASSERT_NO_FATAL_FAILURE(
        make({.marks_from_book = false, .funding_interval_s = 1, .funding_cap_bps = 75}));
    ASSERT_NO_FATAL_FAILURE(carol_long());
    // The book 2% over the index: clamped to 0.75%.
    place(kBob, OrderAction::BID, 1'010, 1);
    place(kBob, OrderAction::ASK, 1'030, 1);
    now = 1'500'000'000;
    round();
    EXPECT_EQ(desk->counters().fundings, 0U) << "the first period is only measured";
    now = 2'500'000'000;
    round();
    EXPECT_EQ(desk->counters().fundings, 1U);
    EXPECT_EQ(balance(kCarol), 1'100 - 75);
    round();
    EXPECT_EQ(desk->counters().fundings, 1U) << "once a period";
    expect_identity();
}

TEST_F(Desk, SettlesAnExpiredContractAtTheMark) {
    core::CoreSymbolSpecification spec = percent_symbol();
    spec.expiry_time = 2'000'000'000;
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false}, spec));
    ASSERT_NO_FATAL_FAILURE(carol_long());
    mark(1'040);
    round();
    EXPECT_EQ(desk->counters().settlements, 0U);
    now = 2'000'000'000;
    round();
    EXPECT_EQ(desk->counters().settlements, 1U);
    EXPECT_EQ(open_volume(kCarol), 0);
    EXPECT_EQ(balance(kCarol), 1'100 + 400);
    round();
    EXPECT_EQ(desk->counters().settlements, 1U) << "settled once";
    expect_identity();
}

TEST_F(Desk, AContractAddedBelowTheOneWatchedIsFollowedAndSettled) {
    core::CoreSymbolSpecification added = percent_symbol();
    added.symbol_id = kSymbol - 1;
    added.expiry_time = 2'000'000'000;
    ASSERT_EQ(core.add_symbol(added), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(make({.marks_from_book = false}));
    desk->add(added);
    OrderCommand marked{};
    marked.command = OrderCommandType::SET_MARK_PRICE;
    marked.symbol = added.symbol_id;
    marked.price = 1'000;
    run(marked);
    now = 2'000'000'000;
    round();
    EXPECT_EQ(desk->counters().settlements, 1U) << "the added contract's mark was not seen";
}

TEST_F(Desk, IgnoresSpotSymbolsAndRunsOnItsOwnThread) {
    core::CoreSymbolSpecification spot{};
    spot.symbol_id = 9;
    spot.base_currency = 11;
    spot.quote_currency = kUsd;
    spot.base_scale_k = 1;
    spot.quote_scale_k = 1;
    FuturesDesk lone{core, {}};
    lone.watch(spot);
    EXPECT_FALSE(lone.watching());
    lone.arm();
    lone.add(spot);
    EXPECT_FALSE(lone.watching()) << "a spot pair added by a reload has no marks to keep";
    ASSERT_NO_FATAL_FAILURE(make({.interval = std::chrono::milliseconds{5}}));
    desk->start();
    for (int i = 0; i < 400 && desk->counters().rounds < 3; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds{5});
    }
    desk->stop();
    EXPECT_GE(desk->counters().rounds, 3U);
    const std::string text = desk->metrics_text();
    EXPECT_NE(text.find("oeme_futures_rounds_total"), std::string::npos);
    EXPECT_NE(text.find("oeme_futures_liquidations_sent_total 0"), std::string::npos);
}

TEST_F(Desk, ADeskStoppedIsNotStartedAgainByALaterContract) {
    ASSERT_NO_FATAL_FAILURE(make({.interval = std::chrono::milliseconds{5}}));
    std::FILE* sink = std::tmpfile();
    ASSERT_NE(sink, nullptr);
    LifecycleLog log{"desk", sink};
    desk->set_log(&log);
    desk->stop();
    desk->start();
    std::this_thread::sleep_for(std::chrono::milliseconds{60});
    EXPECT_EQ(desk->counters().rounds, 0U) << "a desk stopped ran again";
    EXPECT_EQ(count_of(text_of(sink), "\"event\":\"futures_desk\""), 0U)
        << "a start that did nothing logged the desk as started";
    std::fclose(sink);
}

TEST_F(Desk, ADeskWithNoContractNeitherRunsNorListsMetricsUntilTheFirstIsAdded) {
    ASSERT_NO_FATAL_FAILURE(make({.interval = std::chrono::milliseconds{1'000}}));
    std::FILE* sink = std::tmpfile();
    ASSERT_NE(sink, nullptr);
    LifecycleLog log{"desk", sink};
    FuturesDesk lone{core, {.interval = std::chrono::milliseconds{5}, .marks_from_book = false}};
    lone.set_log(&log);
    lone.arm();
    lone.start();
    std::this_thread::sleep_for(std::chrono::milliseconds{40});
    EXPECT_EQ(lone.counters().rounds, 0U) << "the failure case: a desk with no contract ran";
    EXPECT_TRUE(lone.metrics_text().empty()) << lone.metrics_text();
    EXPECT_EQ(count_of(text_of(sink), "\"event\":\"futures_desk\""), 0U);

    lone.add(percent_symbol());
    lone.start();
    for (int i = 0; i < 400 && lone.counters().rounds < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds{5});
    }
    lone.stop();
    EXPECT_GE(lone.counters().rounds, 2U) << "the first contract added did not start the desk";
    EXPECT_NE(lone.metrics_text().find("oeme_futures_rounds_total"), std::string::npos);
    const std::string logged = text_of(sink);
    EXPECT_EQ(count_of(logged, "\"event\":\"futures_desk\""), 1U) << logged;
    EXPECT_NE(logged.find("\"interval_ms\":5"), std::string::npos) << logged;
    EXPECT_NE(logged.find("\"mark_source\":\"ADMIN\""), std::string::npos) << logged;
    std::fclose(sink);
}

} // namespace
} // namespace oeme::app
