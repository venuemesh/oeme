// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>

namespace oeme::core {

struct ExchangeCoreConfig;

/// Raise when the list of settings changes.
inline constexpr std::uint8_t kConfigFingerprintSchema = 1;

/// Only settings that change the core's answers; sizing and layout are left out.
[[nodiscard]] std::uint64_t config_fingerprint(const ExchangeCoreConfig& config) noexcept;

} // namespace oeme::core
