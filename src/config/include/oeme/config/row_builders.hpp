// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/table.hpp"
#include "oeme/core/model/enums.hpp"

#include <chrono>
#include <type_traits>

namespace oeme::config::rows {

template <typename Config, auto... Members>
constexpr auto& at(Config& config) noexcept {
    return (config.*....*Members);
}
template <typename Config, auto... Members>
constexpr const auto& at(const Config& config) noexcept {
    return (config.*....*Members);
}

template <typename Config, auto... Members>
constexpr Row<Config> boolean(std::string_view path,
                              SettingClass klass,
                              std::string_view description) {
    return {
        RowShape{.path = path,
                 .klass = klass,
                 .kind = SettingKind::BOOL,
                 .unit = {},
                 .description = description},
        [](const Config& c) -> SettingValue {
            return static_cast<bool>(at<Config, Members...>(c));
        },
        [](Config& c, const SettingValue& v) { at<Config, Members...>(c) = std::get<bool>(v); }};
}

template <typename Config, auto... Members>
constexpr Row<Config> integer(std::string_view path,
                              SettingClass klass,
                              std::string_view unit,
                              std::int64_t min,
                              std::int64_t max,
                              Constraint constraint,
                              std::string_view description) {
    return {RowShape{.path = path,
                     .klass = klass,
                     .kind = SettingKind::INTEGER,
                     .unit = unit,
                     .min = min,
                     .max = max,
                     .constraint = constraint,
                     .description = description},
            [](const Config& c) -> SettingValue {
                return static_cast<std::int64_t>(at<Config, Members...>(c));
            },
            [](Config& c, const SettingValue& v) {
                using T = std::remove_cvref_t<decltype(at<Config, Members...>(c))>;
                at<Config, Members...>(c) = static_cast<T>(std::get<std::int64_t>(v));
            }};
}

template <typename Config, auto... Members>
constexpr Row<Config> real(std::string_view path,
                           SettingClass klass,
                           std::string_view unit,
                           double min,
                           double max,
                           std::string_view description) {
    return {RowShape{.path = path,
                     .klass = klass,
                     .kind = SettingKind::REAL,
                     .unit = unit,
                     .description = description,
                     .real_min = min,
                     .real_max = max},
            [](const Config& c) -> SettingValue {
                return static_cast<double>(at<Config, Members...>(c));
            },
            [](Config& c, const SettingValue& v) {
                using T = std::remove_cvref_t<decltype(at<Config, Members...>(c))>;
                at<Config, Members...>(c) = static_cast<T>(std::get<double>(v));
            }};
}

template <typename Config, typename Unit, auto... Members>
constexpr Row<Config> duration(std::string_view path,
                               SettingClass klass,
                               std::string_view unit,
                               std::int64_t min,
                               std::int64_t max,
                               std::string_view description) {
    return {RowShape{.path = path,
                     .klass = klass,
                     .kind = SettingKind::INTEGER,
                     .unit = unit,
                     .min = min,
                     .max = max,
                     .description = description},
            [](const Config& c) -> SettingValue {
                return static_cast<std::int64_t>(
                    std::chrono::duration_cast<Unit>(at<Config, Members...>(c)).count());
            },
            [](Config& c, const SettingValue& v) {
                using T = std::remove_cvref_t<decltype(at<Config, Members...>(c))>;
                at<Config, Members...>(c) =
                    std::chrono::duration_cast<T>(Unit{std::get<std::int64_t>(v)});
            }};
}

template <typename Config, auto... Members>
constexpr Row<Config> text(std::string_view path,
                           SettingClass klass,
                           std::string_view description) {
    return {RowShape{.path = path,
                     .klass = klass,
                     .kind = SettingKind::TEXT,
                     .unit = {},
                     .description = description},
            [](const Config& c) -> SettingValue { return std::string{at<Config, Members...>(c)}; },
            [](Config& c, const SettingValue& v) {
                at<Config, Members...>(c) = std::get<std::string>(v);
            }};
}

template <typename Config, const auto& Names, auto... Members>
constexpr Row<Config> word(std::string_view path,
                           SettingClass klass,
                           std::string_view description) {
    return {RowShape{.path = path,
                     .klass = klass,
                     .kind = SettingKind::CHOICE,
                     .unit = {},
                     .choices = Names,
                     .description = description},
            [](const Config& c) -> SettingValue { return std::string{at<Config, Members...>(c)}; },
            [](Config& c, const SettingValue& v) {
                at<Config, Members...>(c) = std::get<std::string>(v);
            }};
}

inline constexpr std::int64_t kMaxCpu = 4095;

template <typename Config, auto... Members>
constexpr Row<Config> cpus(std::string_view path, std::string_view description) {
    return {
        RowShape{.path = path,
                 .klass = SettingClass::RESTART,
                 .kind = SettingKind::CPUS,
                 .unit = {},
                 .min = 0,
                 .max = kMaxCpu,
                 .description = description},
        [](const Config& c) -> SettingValue {
            const auto& list = at<Config, Members...>(c);
            return std::vector<std::int64_t>(list.begin(), list.end());
        },
        [](Config& c, const SettingValue& v) {
            auto& member = at<Config, Members...>(c);
            member.clear();
            for (const std::int64_t cpu : std::get<std::vector<std::int64_t>>(v)) {
                member.push_back(
                    static_cast<typename std::remove_cvref_t<decltype(member)>::value_type>(cpu));
            }
        }};
}

template <typename Config, auto... Members>
constexpr Row<Config> cpu(std::string_view path, std::string_view description) {
    return integer<Config, Members...>(path, SettingClass::RESTART, {}, -1, kMaxCpu,
                                       Constraint::NONE, description);
}

template <typename Config, typename E, const auto& Names, auto... Members>
constexpr Row<Config> choice(std::string_view path,
                             SettingClass klass,
                             std::string_view description) {
    return {RowShape{.path = path,
                     .klass = klass,
                     .kind = SettingKind::CHOICE,
                     .unit = {},
                     .choices = Names,
                     .description = description},
            [](const Config& c) -> SettingValue {
                for (const auto& entry : core::EnumTraits<E>::entries) {
                    if (entry.value == at<Config, Members...>(c)) {
                        return std::string{entry.name};
                    }
                }
                return std::string{};
            },
            [](Config& c, const SettingValue& v) {
                for (const auto& entry : core::EnumTraits<E>::entries) {
                    if (entry.name == std::get<std::string>(v)) {
                        at<Config, Members...>(c) = entry.value;
                    }
                }
            }};
}

} // namespace oeme::config::rows
