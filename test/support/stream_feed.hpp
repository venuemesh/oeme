// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/pipeline/core_clock.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <gtest/gtest.h>

#include <cstdint>

namespace oeme::core::testing {

class SyncFeed {
public:
    explicit SyncFeed(ExchangeCore& core) : core_{core} {}

    void send(const OrderCommand& cmd) {
        if (cmd.command == OrderCommandType::TIME_TICK) {
            now_ = cmd.timestamp;
            static_cast<void>(clock_.tick(cmd.symbol));
            return;
        }
        EXPECT_TRUE(core_.publish_service(cmd)) << name(cmd.command);
        static_cast<void>(core_.drain());
    }

    [[nodiscard]] CoreClock<ExchangeCore>& clock() noexcept { return clock_; }

private:
    ExchangeCore& core_;
    std::int64_t now_ = 0;
    CoreClock<ExchangeCore> clock_{core_, [this] { return now_; }};
};

class PipelinedFeed {
public:
    explicit PipelinedFeed(PipelinedExchangeCore& core) : core_{core} {}

    std::int64_t send(const OrderCommand& cmd) {
        std::int64_t sequence = PipelinedExchangeCore::kRefused;
        if (cmd.command == OrderCommandType::TIME_TICK) {
            now_ = cmd.timestamp;
            sequence = clock_.tick(cmd.symbol);
        } else {
            sequence = core_.submit_service(cmd);
        }
        EXPECT_NE(sequence, PipelinedExchangeCore::kNotPermitted) << name(cmd.command);
        return sequence;
    }

    [[nodiscard]] CoreClock<PipelinedExchangeCore>& clock() noexcept { return clock_; }

private:
    PipelinedExchangeCore& core_;
    std::int64_t now_ = 0;
    CoreClock<PipelinedExchangeCore> clock_{core_, [this] { return now_; }};
};

} // namespace oeme::core::testing
