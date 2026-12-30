// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

namespace oeme::core {

class JitterMonitor;
class PipelinedExchangeCore;
class StandbyReplica;

/// Safe from any thread while the core runs.
[[nodiscard]] std::string primary_metrics(const PipelinedExchangeCore& core);

[[nodiscard]] std::string standby_metrics(const StandbyReplica& standby);

[[nodiscard]] std::string jitter_metrics(const JitterMonitor& jitter);

} // namespace oeme::core
