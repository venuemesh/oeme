// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/wire/order_entry.hpp"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <optional>
#include <string_view>
#include <system_error>

namespace oeme::client {

/// 40 bits of microseconds wrap after about 12.7 days; 0, which the gateway refuses, is skipped.
class OrderIds {
public:
    [[nodiscard]] std::int64_t next(std::int64_t now_us) noexcept {
        last_ = std::max(now_us, last_ + 1);
        if ((last_ & wire::kMaxClientOrderId) == 0) {
            ++last_;
        }
        return last_ & wire::kMaxClientOrderId;
    }

private:
    std::int64_t last_ = 0;
};

[[nodiscard]] inline std::optional<std::int64_t> given_cl_ord_id(
    std::string_view argument) noexcept {
    constexpr std::string_view kPrefix = "id=";
    if (!argument.starts_with(kPrefix)) {
        return std::nullopt;
    }
    const std::string_view digits = argument.substr(kPrefix.size());
    std::int64_t value = 0;
    const auto [end, failed] = std::from_chars(digits.data(), digits.data() + digits.size(), value);
    if (failed != std::errc{} || end != digits.data() + digits.size() || value < 1
        || value > wire::kMaxClientOrderId) {
        return std::nullopt;
    }
    return value;
}

} // namespace oeme::client
