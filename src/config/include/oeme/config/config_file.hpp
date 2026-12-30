// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/node_config.hpp"
#include "oeme/config/table.hpp"

#include <cstdint>
#include <filesystem>
#include <functional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::config {

/// A file without `schema` is version 1; a newer one is refused, not half read.
inline constexpr std::int64_t kConfigSchema = 1;

enum class Secrets : std::uint8_t {
    SHOWN,
    HIDDEN,
};

struct LoadedConfig {
    NodeConfig config{};
    std::vector<std::string> errors{};

    [[nodiscard]] bool ok() const noexcept { return errors.empty(); }
};

struct ConfigSources {
    std::filesystem::path file{};
    std::function<const char*(const char*)> environment{};
    std::vector<std::string> sets{};
};

[[nodiscard]] LoadedConfig parse_config(std::string_view text, std::string_view source = "config");

[[nodiscard]] LoadedConfig load_config(const std::filesystem::path& file);

[[nodiscard]] LoadedConfig load_config(const ConfigSources& sources);

void apply_node_entries(NodeConfig& config,
                        std::span<const Entry> entries,
                        ErrorList& errors,
                        std::vector<const Entry*>& rest);

void unknown_sections(std::span<const Entry* const> rest, ErrorList& errors);

/// `parse_config` reads it back unchanged, except a secret written `"hidden"`.
[[nodiscard]] std::string print_config(const NodeConfig& config, Secrets secrets = Secrets::SHOWN);

[[nodiscard]] std::string exposed_secrets(const std::filesystem::path& file);

[[nodiscard]] std::string settings_markdown();

} // namespace oeme::config
