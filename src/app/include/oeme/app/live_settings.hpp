// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/node_config.hpp"

#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace oeme::app {

[[nodiscard]] std::span<const std::string_view> applied_live() noexcept;

struct SettingChange {
    std::int32_t result = 0;
    std::string text;
    std::string path;
};

/// A `LIVE` row is set only if the whole configuration still holds; other rows never are.
[[nodiscard]] SettingChange change_setting(config::NodeConfig& live, std::string_view text);

} // namespace oeme::app
