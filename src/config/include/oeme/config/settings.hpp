// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/node_config.hpp"
#include "oeme/config/table.hpp"

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace oeme::config {

using Setting = Row<NodeConfig>;

[[nodiscard]] std::span<const Setting> settings() noexcept;

[[nodiscard]] const Setting* find_setting(std::string_view path) noexcept;

[[nodiscard]] std::span<const std::string_view> sections() noexcept;

[[nodiscard]] std::span<const Setting> core_settings() noexcept;
[[nodiscard]] std::span<const std::string_view> core_sections() noexcept;

[[nodiscard]] std::vector<std::pair<std::int64_t, std::string_view>> pinned_cpus(
    const NodeConfig& config);
[[nodiscard]] std::vector<std::string> validate(const NodeConfig& config);

[[nodiscard]] std::vector<std::string> validate_node(const NodeConfig& config);

} // namespace oeme::config
