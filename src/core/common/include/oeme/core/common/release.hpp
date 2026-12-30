// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>
#include <string_view>

namespace oeme::core {

struct ReleaseIdentity {
    std::string_view version;
    std::string_view commit;
    std::string_view compiler;
    std::string_view build_type;
    std::string_view pgo;
};

[[nodiscard]] ReleaseIdentity release_identity() noexcept;

[[nodiscard]] std::string release_line(std::string_view program);

} // namespace oeme::core
