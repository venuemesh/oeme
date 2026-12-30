// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/build_info.hpp"

namespace oeme::core {
namespace {

// Clang defines __GNUC__ as well, so it has to be tested first.
#if defined(__clang__)
constexpr std::string_view kCompiler = "Clang " __clang_version__;
#elif defined(__GNUC__)
constexpr std::string_view kCompiler = "GCC " __VERSION__;
#else
constexpr std::string_view kCompiler = "unknown";
#endif

#if defined(NDEBUG)
constexpr std::string_view kBuildType = "optimised";
#else
constexpr std::string_view kBuildType = "debug";
#endif

#if defined(__SANITIZE_ADDRESS__)
constexpr bool kSanitizers = true;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
constexpr bool kSanitizers = true;
#else
constexpr bool kSanitizers = false;
#endif
#else
constexpr bool kSanitizers = false;
#endif

#if defined(__cpp_rtti)
constexpr bool kRtti = true;
#else
constexpr bool kRtti = false;
#endif

#if defined(OEME_LTO_ACTIVE)
constexpr bool kLto = OEME_LTO_ACTIVE != 0;
#else
constexpr bool kLto = false;
#endif

#if defined(OEME_WRAPV_ACTIVE)
constexpr bool kWrapv = OEME_WRAPV_ACTIVE != 0;
#else
constexpr bool kWrapv = false;
#endif

} // namespace

BuildInfo build_info() noexcept {
    return BuildInfo{
        .compiler = kCompiler,
        .build_type = kBuildType,
        // No cast: __cplusplus is `long`, int64_t on LP64, and -Wuseless-cast rejects one.
        .cpp_standard = __cplusplus,
        .lto = kLto,
        .sanitizers = kSanitizers,
        .rtti = kRtti,
        .wrapv = kWrapv,
    };
}

std::string_view build_summary() noexcept {
    return kCompiler;
}

} // namespace oeme::core
