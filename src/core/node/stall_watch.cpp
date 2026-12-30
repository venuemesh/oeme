// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/node/stall_watch.hpp"

#include <algorithm>
#include <limits>

namespace oeme::core {

std::vector<StageMark> primary_stages(const PipelinedExchangeCore::StagePositions& positions) {
    std::vector<StageMark> out;
    const std::int64_t target = positions.claimed;
    const auto add = [&](std::string name, std::int64_t position, bool waits_on_peer = false,
                         bool lags_while_idle = false) {
        out.push_back(StageMark{.name = std::move(name),
                                .position = position,
                                .target = target,
                                .waits_on_peer = waits_on_peer,
                                .lags_while_idle = lags_while_idle});
    };
    // A full retained copy back-pressures journal and grouping: the standby's stall, not ours.
    const bool held = positions.held_by_standby;
    add("grouping", positions.grouping, held);
    // -2: no journal or no replication.
    if (positions.journal != -2) {
        add("journal", positions.journal, held);
        add("durable", positions.durable, held);
    }
    for (std::size_t i = 0; i < positions.risk.size(); ++i) {
        add("risk " + std::to_string(i), positions.risk[i]);
    }
    for (std::size_t i = 0; i < positions.matching.size(); ++i) {
        add("matching " + std::to_string(i), positions.matching[i]);
    }
    for (std::size_t i = 0; i < positions.settle.size(); ++i) {
        add("settle " + std::to_string(i), positions.settle[i], false, true);
    }
    if (positions.replicated != -2) {
        // Waits on the standby's acknowledgement and the witness's lease.
        add("replicated", positions.replicated, true);
    }
    add("results", positions.results);
    return out;
}

std::string stage_behind(std::span<const StageMark> stages) {
    for (const StageMark& stage : stages) {
        if (stage.position < stage.target) {
            return stage.name;
        }
    }
    return {};
}

std::string StallWatch::observe(std::span<const StageMark> stages,
                                Clock::time_point at,
                                std::chrono::nanoseconds bound) {
    if (seen_.size() != stages.size()) {
        seen_.assign(stages.size(), Seen{.position = 0, .since = at});
        for (std::size_t i = 0; i < stages.size(); ++i) {
            seen_[i].position = stages[i].position;
        }
    }
    std::string stalled;
    // Peer-held stages, and later ones that reached them, restart their clocks; others are judged.
    std::int64_t peer_at = std::numeric_limits<std::int64_t>::max();
    for (std::size_t i = 0; i < stages.size(); ++i) {
        Seen& seen = seen_[i];
        const StageMark& stage = stages[i];
        if (stage.position != seen.position || stage.position >= stage.target
            || stage.lags_while_idle) {
            seen.position = stage.position;
            seen.since = at;
            continue;
        }
        if (stage.waits_on_peer) {
            peer_at = std::min(peer_at, stage.position);
        }
        if (stage.waits_on_peer || stage.position >= peer_at) {
            seen.since = at;
            continue;
        }
        if (stalled.empty() && at - seen.since >= bound) {
            stalled = stage.name;
        }
    }
    return stalled;
}

} // namespace oeme::core
