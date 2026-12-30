// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/table.hpp"

#include <string>
#include <string_view>
#include <vector>

namespace oeme::config {

/// One entry per value, keyed "table.key" or "array.N.key".
struct Document {
    std::vector<Entry> entries;
    std::vector<std::string> errors;
};

[[nodiscard]] Document parse_document(std::string_view text, std::string_view source);

[[nodiscard]] bool read_file(const std::string& path, std::string& text, std::string& error);

} // namespace oeme::config
