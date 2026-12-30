// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/matching/matching_engine_router.hpp"
#include "oeme/core/risk/risk_engine.hpp"
#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/model/shard.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/risk/user_profile_service.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;

constexpr std::int32_t kSymbolCount = 8;
constexpr std::int32_t kFirstSymbol = 240;

CoreSymbolSpecification symbol_at(std::int32_t index) {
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

bool wrote(const OrderCommand& after, const OrderCommand& before) noexcept {
    return after.result_code != before.result_code || after.matcher_event != before.matcher_event
           || after.market_data != before.market_data || after.action != before.action;
}

class Fleet {
public:
    Fleet(std::int32_t risk_shards, std::int32_t matching_shards)
        : matching_mask_{matching_shards - 1} {
        for (std::int32_t id = 0; id < risk_shards; ++id) {
            symbols_.push_back(std::make_unique<SymbolSpecificationProvider>());
            users_.push_back(std::make_unique<UserProfileService>());
            risk_.push_back(std::make_unique<RiskEngine>(*symbols_.back(), *users_.back(),
                                                         RiskEngineConfig{},
                                                         ShardSpec::of(id, risk_shards)));
        }
        for (std::int32_t id = 0; id < matching_shards; ++id) {
            pools_.push_back(std::make_unique<MatcherEventPool>(4096));
            matching_.push_back(std::make_unique<MatchingEngineRouter>(
                *pools_.back(), MatchingEngineConfig{}, ShardSpec::of(id, matching_shards)));
        }
    }

    void add_symbol(const CoreSymbolSpecification& spec) {
        for (auto& provider : symbols_) {
            ASSERT_EQ(provider->add_symbol(spec), CommandResultCode::SUCCESS);
        }
        for (auto& router : matching_) {
            router->add_symbol(spec);
        }
    }

    std::size_t risk_writers = 0;
    std::size_t matching_writers = 0;

    void process(OrderCommand& cmd) {
        risk_writers = 0;
        OrderCommand merged = cmd;
        for (auto& engine : risk_) {
            OrderCommand probe = cmd;
            engine->pre_process(probe);
            if (wrote(probe, cmd)) {
                ++risk_writers;
                merged = probe;
            }
        }
        cmd = merged;

        matching_writers = 0;
        merged = cmd;
        for (auto& router : matching_) {
            OrderCommand probe = cmd;
            router->process(probe);
            if (wrote(probe, cmd)) {
                ++matching_writers;
                merged = probe;
            }
        }
        cmd = merged;

        MatcherEventPool& pool = *pools_[static_cast<std::size_t>(cmd.symbol & matching_mask_)];
        for (auto& engine : risk_) {
            engine->post_process(cmd, pool);
        }
        pool.release_chain(cmd.matcher_event);
        cmd.matcher_event = kNoEvent;
        cmd.market_data = nullptr;
    }

    [[nodiscard]] const UserProfile* profile(std::int64_t uid) const {
        for (const auto& service : users_) {
            if (const UserProfile* found = service->find(uid)) {
                return found;
            }
        }
        return nullptr;
    }

    [[nodiscard]] int holders_of(std::int64_t uid) const {
        int holders = 0;
        for (const auto& service : users_) {
            holders += service->find(uid) != nullptr ? 1 : 0;
        }
        return holders;
    }

    [[nodiscard]] std::map<std::int32_t, std::int64_t> merged_fees() const {
        std::map<std::int32_t, std::int64_t> total;
        for (const auto& engine : risk_) {
            engine->for_each_fee([&total](std::int32_t currency, std::int64_t amount) {
                total[currency] += amount;
            });
        }
        return total;
    }

    [[nodiscard]] const OrderBook* book(std::int32_t symbol) const {
        return matching_[static_cast<std::size_t>(symbol & matching_mask_)]->book(symbol);
    }

    [[nodiscard]] std::size_t total_books() const {
        std::size_t total = 0;
        for (const auto& router : matching_) {
            total += router->symbol_count();
        }
        return total;
    }

    [[nodiscard]] std::size_t total_profiles() const {
        std::size_t total = 0;
        for (const auto& service : users_) {
            total += service->profile_count();
        }
        return total;
    }

    template <typename Report, typename Deserialize>
    [[nodiscard]] std::optional<Report> merged_report(const ReportQuery& query,
                                                      Deserialize&& parse) const {
        Report merged;
        for (const auto& engine : risk_) {
            const auto payload = engine->process_report(query);
            if (!payload.has_value()) {
                continue;
            }
            const auto partial = parse(*payload);
            if (!partial.has_value()) {
                return std::nullopt;
            }
            merged.merge(*partial);
        }
        for (const auto& router : matching_) {
            const auto payload = router->process_report(query);
            if (!payload.has_value()) {
                continue;
            }
            const auto partial = parse(*payload);
            if (!partial.has_value()) {
                return std::nullopt;
            }
            merged.merge(*partial);
        }
        return merged;
    }

    [[nodiscard]] bool validate_internal_state() const {
        for (const auto& service : users_) {
            if (!service->validate_internal_state()) {
                return false;
            }
        }
        for (const auto& router : matching_) {
            if (!router->validate_internal_state()) {
                return false;
            }
        }
        return true;
    }

private:
    std::int32_t matching_mask_;
    std::vector<std::unique_ptr<SymbolSpecificationProvider>> symbols_;
    std::vector<std::unique_ptr<UserProfileService>> users_;
    std::vector<std::unique_ptr<RiskEngine>> risk_;
    std::vector<std::unique_ptr<MatcherEventPool>> pools_;
    std::vector<std::unique_ptr<MatchingEngineRouter>> matching_;
};

std::vector<OrderCommand> make_stream(std::uint64_t seed, int trading_commands) {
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

        if (i % 97 == 0) {
            OrderCommand nop{};
            nop.command = OrderCommandType::NOP;
            nop.timestamp = i + 1;
            stream.push_back(nop);
        }
    }

    return stream;
}

class Sharding : public ::testing::TestWithParam<std::pair<std::int32_t, std::int32_t>> {};

TEST_P(Sharding, AFleetOfShardsIsTheSameFunctionAsOneOfEach) {
    const auto [risk_shards, matching_shards] = GetParam();

    const std::vector<OrderCommand> stream = make_stream(0x5A4D, 3'000);

    Fleet single{1, 1};
    Fleet fleet{risk_shards, matching_shards};
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_NO_FATAL_FAILURE(single.add_symbol(symbol_at(i)));
        ASSERT_NO_FATAL_FAILURE(fleet.add_symbol(symbol_at(i)));
    }

    std::set<std::int64_t> uids;

    for (std::size_t i = 0; i < stream.size(); ++i) {
        OrderCommand expected = stream[i];
        OrderCommand actual = stream[i];
        uids.insert(expected.uid);

        single.process(expected);
        fleet.process(actual);

        const std::string where = "command " + std::to_string(i) + " ("
                                  + std::string{name(stream[i].command)}
                                  + " symbol=" + std::to_string(stream[i].symbol)
                                  + " uid=" + std::to_string(stream[i].uid) + ")";

        ASSERT_EQ(actual.result_code, expected.result_code) << where;
        ASSERT_EQ(actual.action, expected.action) << where << ", side written back";

        // One writer per stage: two shards writing the same code would race once they are threads.
        ASSERT_LE(fleet.risk_writers, 1U)
            << where << ": " << fleet.risk_writers << " risk shards wrote the result code";
        ASSERT_LE(fleet.matching_writers, 1U)
            << where << ": " << fleet.matching_writers << " matching shards wrote the result code";
    }

    EXPECT_EQ(fleet.total_books(), static_cast<std::size_t>(kSymbolCount));

    ASSERT_TRUE(fleet.validate_internal_state());

    for (const std::int64_t uid : uids) {
        ASSERT_LE(fleet.holders_of(uid), 1) << "uid " << uid << " lives in two shards";
        const UserProfile* expected = single.profile(uid);
        const UserProfile* actual = fleet.profile(uid);
        ASSERT_EQ(expected == nullptr, actual == nullptr) << "uid " << uid;
        if (expected != nullptr) {
            EXPECT_EQ(actual->state_hash(), expected->state_hash()) << "uid " << uid;
        }
    }
    EXPECT_EQ(fleet.total_profiles(), single.total_profiles());

    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        const OrderBook* expected = single.book(symbol);
        const OrderBook* actual = fleet.book(symbol);
        ASSERT_NE(expected, nullptr) << "symbol " << symbol;
        ASSERT_NE(actual, nullptr) << "symbol " << symbol << " has no book in any shard";
        EXPECT_EQ(actual->state_hash(), expected->state_hash()) << "symbol " << symbol;
    }

    const auto expected_fees = single.merged_fees();
    const auto actual_fees = fleet.merged_fees();
    EXPECT_EQ(actual_fees, expected_fees);
    EXPECT_GT(expected_fees.at(kUsd), 0) << "the stream never traded, so nothing was proven";
}

INSTANTIATE_TEST_SUITE_P(Fleets,
                         Sharding,
                         ::testing::Values(std::pair{1, 1},
                                           std::pair{1, 2},
                                           std::pair{1, 4},
                                           std::pair{2, 1},
                                           std::pair{2, 2},
                                           std::pair{2, 4}));

std::vector<OrderCommand> binary_frames(std::span<const std::byte> payload,
                                        std::int32_t transfer_id) {
    std::vector<OrderCommand> commands;
    for (const BinaryFrame& frame : split_into_frames(pack_payload(payload))) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = transfer_id;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];
        commands.push_back(cmd);
    }
    return commands;
}

TEST(ShardedEngines, AGlobalBinaryCommandIsAppliedByAllAndAnsweredByOne) {
    Fleet fleet{2, 4};

    AddSymbolsCommand add;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        add.symbols.push_back(symbol_at(i));
    }
    const std::vector<std::byte> payload = serialize(add);

    std::vector<OrderCommand> frames = binary_frames(payload, 77);
    ASSERT_GT(frames.size(), 1U) << "a single-frame transfer would not test assembly";

    for (OrderCommand& frame : frames) {
        fleet.process(frame);
        EXPECT_LE(fleet.risk_writers, 1U) << "risk shards disagreed about who answers";
        EXPECT_LE(fleet.matching_writers, 1U) << "matching shards disagreed about who answers";
    }
    EXPECT_EQ(frames.back().result_code, CommandResultCode::SUCCESS);

    EXPECT_EQ(fleet.total_books(), static_cast<std::size_t>(kSymbolCount));
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_NE(fleet.book(kFirstSymbol + i), nullptr) << "symbol " << (kFirstSymbol + i);
    }
}

TEST(ShardedEngines, ResetIsAppliedByAllAndAnsweredByOne) {
    Fleet fleet{2, 4};
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_NO_FATAL_FAILURE(fleet.add_symbol(symbol_at(i)));
    }

    OrderCommand add_user{};
    add_user.command = OrderCommandType::ADD_USER;
    add_user.uid = 101;
    fleet.process(add_user);
    ASSERT_EQ(add_user.result_code, CommandResultCode::SUCCESS);
    ASSERT_EQ(fleet.total_profiles(), 1U);

    OrderCommand reset{};
    reset.command = OrderCommandType::RESET;
    fleet.process(reset);

    EXPECT_EQ(reset.result_code, CommandResultCode::SUCCESS);
    EXPECT_LE(fleet.risk_writers, 1U);
    EXPECT_LE(fleet.matching_writers, 1U);
    EXPECT_EQ(fleet.total_profiles(), 0U) << "every shard was supposed to act on it";
    EXPECT_EQ(fleet.total_books(), 0U);
}

TEST_P(Sharding, MergedReportsEqualTheUnshardedOnes) {
    const auto [risk_shards, matching_shards] = GetParam();
    const std::vector<OrderCommand> stream = make_stream(0x5A4D, 3'000);

    Fleet single{1, 1};
    Fleet fleet{risk_shards, matching_shards};
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_NO_FATAL_FAILURE(single.add_symbol(symbol_at(i)));
        ASSERT_NO_FATAL_FAILURE(fleet.add_symbol(symbol_at(i)));
    }
    for (const OrderCommand& command : stream) {
        OrderCommand a = command;
        OrderCommand b = command;
        single.process(a);
        fleet.process(b);
    }

    const ReportQuery total{ReportType::TOTAL_CURRENCY_BALANCE, 0};
    const auto expected_total =
        single.merged_report<TotalCurrencyBalanceReport>(total, deserialize_total_balance);
    const auto actual_total =
        fleet.merged_report<TotalCurrencyBalanceReport>(total, deserialize_total_balance);
    ASSERT_TRUE(expected_total.has_value());
    ASSERT_TRUE(actual_total.has_value());
    EXPECT_EQ(actual_total->account_balances, expected_total->account_balances);
    EXPECT_EQ(actual_total->orders_balances, expected_total->orders_balances);
    EXPECT_EQ(actual_total->fees, expected_total->fees);
    EXPECT_EQ(actual_total->adjustments, expected_total->adjustments);
    EXPECT_EQ(actual_total->suspends, expected_total->suspends);
    EXPECT_TRUE(actual_total->identity_holds())
        << "the balance identity does not close over the merged shards";

    for (const std::int64_t uid : {std::int64_t{100}, std::int64_t{103}, std::int64_t{111}}) {
        const ReportQuery single_user{ReportType::SINGLE_USER_REPORT, uid};
        const auto expected =
            single.merged_report<SingleUserReport>(single_user, deserialize_single_user);
        const auto actual =
            fleet.merged_report<SingleUserReport>(single_user, deserialize_single_user);
        ASSERT_TRUE(expected.has_value());
        ASSERT_TRUE(actual.has_value());
        EXPECT_EQ(actual->found, expected->found) << "uid " << uid;
        EXPECT_EQ(actual->status, expected->status) << "uid " << uid;
        EXPECT_EQ(actual->balances, expected->balances) << "uid " << uid;
        EXPECT_EQ(actual->orders, expected->orders) << "uid " << uid;
        EXPECT_EQ(actual->positions, expected->positions) << "uid " << uid;
    }
}

TEST_P(Sharding, EveryShardAnswersTheStateHashUnderItsOwnKey) {
    const auto [risk_shards, matching_shards] = GetParam();

    Fleet fleet{risk_shards, matching_shards};
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_NO_FATAL_FAILURE(fleet.add_symbol(symbol_at(i)));
    }

    const ReportQuery query{ReportType::STATE_HASH, 0};
    const auto report = fleet.merged_report<StateHashReport>(query, deserialize_state_hash);
    ASSERT_TRUE(report.has_value());

    // Three keys per risk shard -- symbols, users, the engine itself -- and one per matching shard.
    EXPECT_EQ(report->hashes.size(), static_cast<std::size_t>(3 * risk_shards + matching_shards));
}

TEST(ShardedEngines, AShardThatDoesNotLeadWritesNothingForAGlobalCommand) {
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine follower_risk{symbols, users, RiskEngineConfig{}, ShardSpec::of(1, 2)};

    MatcherEventPool pool{4096};
    MatchingEngineRouter follower_matching{pool, MatchingEngineConfig{}, ShardSpec::of(1, 4)};

    ASSERT_EQ(users.add_user(101), CommandResultCode::SUCCESS);
    follower_matching.add_symbol(symbol_at(1)); // 241 & 3 == 1, so this shard owns it
    ASSERT_EQ(follower_matching.symbol_count(), 1U);

    for (const OrderCommandType type : {OrderCommandType::NOP, OrderCommandType::RESET}) {
        OrderCommand cmd{};
        cmd.command = type;

        follower_risk.pre_process(cmd);
        EXPECT_EQ(cmd.result_code, CommandResultCode::NEW)
            << "risk shard 1 answered for " << name(type);

        follower_matching.process(cmd);
        EXPECT_EQ(cmd.result_code, CommandResultCode::NEW)
            << "matching shard 1 answered for " << name(type);
    }

    EXPECT_EQ(users.profile_count(), 0U);
    EXPECT_EQ(follower_matching.symbol_count(), 0U);
}

TEST(ShardedEngines, AFollowerAppliesABinaryCommandWithoutAnsweringForIt) {
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine follower_risk{symbols, users, RiskEngineConfig{}, ShardSpec::of(1, 2)};

    MatcherEventPool pool{4096};
    MatchingEngineRouter follower_matching{pool, MatchingEngineConfig{}, ShardSpec::of(1, 4)};

    AddSymbolsCommand add;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        add.symbols.push_back(symbol_at(i));
    }

    for (OrderCommand& frame : binary_frames(serialize(add), 31)) {
        follower_risk.pre_process(frame);
        follower_matching.process(frame);
        EXPECT_EQ(frame.result_code, CommandResultCode::NEW) << "a follower answered";
    }

    EXPECT_EQ(symbols.size(), static_cast<std::size_t>(kSymbolCount));
    EXPECT_EQ(follower_matching.symbol_count(), 2U);
}

TEST(ShardedEngines, BothEnginesSkipTheSameSymbolsOfABulkLoad) {
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine risk{symbols, users, RiskEngineConfig{}};
    MatcherEventPool pool{4096};
    MatchingEngineRouter matching{pool, MatchingEngineConfig{}};

    AddSymbolsCommand add;
    add.symbols.push_back(symbol_at(0));
    CoreSymbolSpecification option = symbol_at(1);
    option.type = SymbolType::OPTION;
    add.symbols.push_back(option);

    for (OrderCommand& frame : binary_frames(serialize(add), 41)) {
        risk.pre_process(frame);
        matching.process(frame);
    }
    EXPECT_EQ(matching.symbol_count(), 1U);
    EXPECT_EQ(symbols.size(), 1U);
    EXPECT_EQ(symbols.find(option.symbol_id), nullptr);
}

TEST(ShardedEngines, OnlyTheOwningMatchingShardBuildsABook) {
    Fleet fleet{1, 4};
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_NO_FATAL_FAILURE(fleet.add_symbol(symbol_at(i)));
    }
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        EXPECT_NE(fleet.book(kFirstSymbol + i), nullptr) << "symbol " << (kFirstSymbol + i);
    }
}

TEST(ShardedEngines, AShardSkippingAnotherShardsCancelStillTakesItsMarket) {
    constexpr std::int32_t kFutures = 300;
    SymbolSpecificationProvider symbols;
    ASSERT_EQ(symbols.add_symbol(CoreSymbolSpecification{
                  .base_scale_k = 1,
                  .quote_scale_k = 1,
                  .taker_fee = 3,
                  .maker_fee = 1,
                  .margin_buy = 100,
                  .margin_sell = 100,
                  .symbol_id = kFutures,
                  .base_currency = kXbt,
                  .quote_currency = kUsd,
                  .type = SymbolType::FUTURES_CONTRACT,
              }),
              CommandResultCode::SUCCESS);
    UserProfileService users;
    RiskEngineConfig config;
    config.margin_trading_enabled = true;
    const ShardSpec shard = ShardSpec::of(1, 2);
    RiskEngine risk{symbols, users, config, shard};

    constexpr std::int64_t kOthers = 2;
    ASSERT_FALSE(shard.owns(kOthers));

    MatcherEventPool pool{16};
    const EventRef reduce = pool.acquire();
    pool[reduce] = MatcherTradeEvent{};
    pool[reduce].event_type = MatcherEventType::REDUCE;
    pool[reduce].next = kNoEvent;
    pool[reduce].size = 1;
    pool[reduce].price = 1'200;

    L2MarketData market;
    market.add_ask(L2Level{.price = 1'400, .volume = 1, .orders = 1});
    market.add_bid(L2Level{.price = 1'100, .volume = 1, .orders = 1});

    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.uid = kOthers;
    cancel.symbol = kFutures;
    cancel.order_id = 9;
    cancel.action = OrderAction::BID;
    cancel.price = 1'200;
    cancel.size = 1;
    cancel.result_code = CommandResultCode::SUCCESS;
    cancel.matcher_event = reduce;
    cancel.market_data = &market;
    risk.post_process(cancel, pool);

    EXPECT_EQ(risk.last_prices().get(kFutures),
              (LastPrice{.ask_price = 1'400, .bid_price = 1'100}));
}

TEST(ShardedEngines, AShardOwningNeitherSideStillTakesTheTradePrice) {
    constexpr std::int32_t kFutures = 300;
    SymbolSpecificationProvider symbols;
    ASSERT_EQ(symbols.add_symbol(CoreSymbolSpecification{
                  .base_scale_k = 1,
                  .quote_scale_k = 1,
                  .margin_buy = 100,
                  .margin_sell = 100,
                  .symbol_id = kFutures,
                  .base_currency = kXbt,
                  .quote_currency = kUsd,
                  .type = SymbolType::FUTURES_CONTRACT,
              }),
              CommandResultCode::SUCCESS);
    UserProfileService users;
    RiskEngineConfig config;
    config.margin_trading_enabled = true;
    const ShardSpec shard = ShardSpec::of(1, 2);
    RiskEngine risk{symbols, users, config, shard};

    constexpr std::int64_t kTaker = 2;
    constexpr std::int64_t kMaker = 4;
    ASSERT_FALSE(shard.owns(kTaker));
    ASSERT_FALSE(shard.owns(kMaker));

    MatcherEventPool pool{16};
    const EventRef trade = pool.acquire();
    pool[trade] = MatcherTradeEvent{};
    pool[trade].event_type = MatcherEventType::TRADE;
    pool[trade].next = kNoEvent;
    pool[trade].size = 1;
    pool[trade].price = 1'250;
    pool[trade].matched_order_uid = kMaker;
    pool[trade].matched_order_id = 7;
    pool[trade].matched_order_completed = true;
    pool[trade].active_order_completed = true;

    OrderCommand place{};
    place.command = OrderCommandType::PLACE_ORDER;
    place.uid = kTaker;
    place.symbol = kFutures;
    place.order_id = 8;
    place.action = OrderAction::BID;
    place.order_type = OrderType::GTC;
    place.price = 1'250;
    place.size = 1;
    place.result_code = CommandResultCode::SUCCESS;
    place.matcher_event = trade;
    risk.post_process(place, pool);

    EXPECT_EQ(risk.trade_price(kFutures), 1'250);
    EXPECT_EQ(risk.valuation(kFutures), (LastPrice{.ask_price = 1'250, .bid_price = 1'250}));
    EXPECT_EQ(users.find(kTaker), nullptr) << "nothing of the owners' accounts is kept here";

    const EventRef reduce = pool.acquire();
    pool[reduce] = MatcherTradeEvent{};
    pool[reduce].event_type = MatcherEventType::REDUCE;
    pool[reduce].next = kNoEvent;
    pool[reduce].size = 1;
    pool[reduce].price = 1'300;
    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.uid = kTaker;
    cancel.symbol = kFutures;
    cancel.order_id = 9;
    cancel.action = OrderAction::BID;
    cancel.price = 1'300;
    cancel.size = 1;
    cancel.result_code = CommandResultCode::SUCCESS;
    cancel.matcher_event = reduce;
    risk.post_process(cancel, pool);
    EXPECT_EQ(risk.trade_price(kFutures), 1'250);
}

} // namespace
} // namespace oeme::core
