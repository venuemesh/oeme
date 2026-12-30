// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/node_config.hpp"
#include "oeme/config/reference.hpp"

#include <string>
#include <string_view>
#include <vector>

namespace oeme::config::profile {

inline constexpr std::string_view kProduction = "production";

[[nodiscard]] bool production(const NodeConfig& config);

[[nodiscard]] std::string archive(const NodeConfig& config);

[[nodiscard]] std::string cluster_key(const NodeConfig& config);

[[nodiscard]] std::string witness_by_name(const NodeConfig& config);

[[nodiscard]] std::string adjust_limit(const NodeConfig& config);

[[nodiscard]] std::string operators(const NodeConfig& config);

[[nodiscard]] std::string funding_without_index(const NodeConfig& config);

[[nodiscard]] std::string admin_marks_without_admin(const NodeConfig& config);

[[nodiscard]] std::vector<std::string> unbanded_symbols(const ReferenceData& data);

[[nodiscard]] std::vector<std::string> halts_without_ticks(const NodeConfig& config,
                                                           const ReferenceData& data);

[[nodiscard]] std::vector<std::string> findings(const NodeConfig& config);

[[nodiscard]] std::vector<std::string> findings(const NodeConfig& config,
                                                const ReferenceData& data);

} // namespace oeme::config::profile
