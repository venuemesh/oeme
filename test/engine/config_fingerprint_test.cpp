// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/engine/exchange_core.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

/// Worked out by hand from the encoding, not by running the function.
constexpr std::uint64_t kPinnedDefault = 0xC11B3669675CDCD7ULL;

struct Change {
    std::string what;
    std::function<void(ExchangeCoreConfig&)> apply;
};

TEST(ConfigFingerprint, TheSameSettingsGiveTheSameFingerprint) {
    EXPECT_EQ(config_fingerprint(ExchangeCoreConfig{}), config_fingerprint(ExchangeCoreConfig{}));
}

TEST(ConfigFingerprint, EverySettingThatChangesAnswersMovesIt) {
    const std::uint64_t base = config_fingerprint(ExchangeCoreConfig{});
    const std::vector<Change> changes{
        {"risk processing, risk's",
         [](ExchangeCoreConfig& c) { c.risk.risk_processing_enabled = false; }},
        {"margin trading, risk's",
         [](ExchangeCoreConfig& c) { c.risk.margin_trading_enabled = true; }},
        {"risk processing, matching's",
         [](ExchangeCoreConfig& c) { c.matching.risk_processing_enabled = false; }},
        {"margin trading, matching's",
         [](ExchangeCoreConfig& c) { c.matching.margin_trading_enabled = true; }},
        {"self-trade prevention",
         [](ExchangeCoreConfig& c) {
             c.matching.self_trade_prevention = SelfTradePrevention::CANCEL_BOTH;
         }},
        {"size increase",
         [](ExchangeCoreConfig& c) { c.matching.size_increase = SizeIncreasePolicy::REJECT; }},
        {"L2 for every command",
         [](ExchangeCoreConfig& c) { c.matching.send_l2_for_every_command = true; }},
        {"L2 depth", [](ExchangeCoreConfig& c) { c.matching.l2_refresh_depth += 1; }},
    };
    std::vector<std::uint64_t> seen{base};
    for (const Change& change : changes) {
        ExchangeCoreConfig config;
        change.apply(config);
        const std::uint64_t moved = config_fingerprint(config);
        for (const std::uint64_t other : seen) {
            EXPECT_NE(moved, other) << change.what;
        }
        seen.push_back(moved);
    }
}

TEST(ConfigFingerprint, SizingAndKeysDoNotMoveIt) {
    const std::uint64_t base = config_fingerprint(ExchangeCoreConfig{});
    ExchangeCoreConfig config;
    config.event_pool_capacity *= 4;
    config.matching.expected_resting_orders[240] = 100'000;
    config.matching.order_id_hash_key = 0x1234'5678'9ABC'DEF1ULL;
    EXPECT_EQ(config_fingerprint(config), base);
}

TEST(ConfigFingerprint, TheEncodingIsPinned) {
    // FNV-1a over schema 1 and the defaults; a change here means raising the schema.
    EXPECT_EQ(config_fingerprint(ExchangeCoreConfig{}), kPinnedDefault);
}

} // namespace
} // namespace oeme::core
