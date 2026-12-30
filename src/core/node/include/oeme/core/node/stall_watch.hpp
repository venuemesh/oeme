// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <chrono>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace oeme::core {

struct StageMark {
    std::string name;
    std::int64_t position = 0;
    std::int64_t target = 0;
    /// Waits on another machine (standby, witness): restarting this node would cure nothing.
    bool waits_on_peer = false;
    /// Behind by design while idle: R2 settles a group only when the next starts.
    /// R2 runs on R1's thread, so a stuck R2 shows up as a stuck R1.
    bool lags_while_idle = false;
};

[[nodiscard]] std::vector<StageMark> primary_stages(
    const PipelinedExchangeCore::StagePositions& positions);

[[nodiscard]] std::string stage_behind(std::span<const StageMark> stages);

class StallWatch {
public:
    using Clock = std::chrono::steady_clock;

    [[nodiscard]] std::string observe(std::span<const StageMark> stages,
                                      Clock::time_point at,
                                      std::chrono::nanoseconds bound);

private:
    struct Seen {
        std::int64_t position = 0;
        Clock::time_point since{};
    };
    std::vector<Seen> seen_;
};

} // namespace oeme::core
