// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <string_view>

namespace oeme::core {

struct BuildInfo {
    std::string_view compiler;
    std::string_view build_type;
    std::int64_t cpp_standard;
    bool lto;
    bool sanitizers;
    bool rtti;

    bool wrapv;
};

[[nodiscard]] BuildInfo build_info() noexcept;

[[nodiscard]] std::string_view build_summary() noexcept;

} // namespace oeme::core
