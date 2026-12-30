// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/release.hpp"

#include "git_commit.hpp"
#include "release_config.hpp"

namespace oeme::core {

ReleaseIdentity release_identity() noexcept {
    return ReleaseIdentity{.version = release_config::kVersion,
                           .commit = OEME_GIT_COMMIT,
                           .compiler = release_config::kCompiler,
                           .build_type = release_config::kBuildType,
                           .pgo = release_config::kPgo};
}

std::string release_line(std::string_view program) {
    const ReleaseIdentity id = release_identity();
    std::string out{program};
    out += ' ';
    out += id.version;
    out += " (commit ";
    out += id.commit;
    out += ", ";
    out += id.compiler;
    out += ", ";
    out += id.build_type;
    out += ", pgo ";
    out += id.pgo;
    out += ')';
    return out;
}

} // namespace oeme::core
