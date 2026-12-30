// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <mutex>
#include <string>
#include <string_view>
#include <variant>

namespace oeme::app {

class LifecycleLog {
public:
    struct Field {
        std::string_view name;
        std::variant<std::int64_t, std::string_view> value;

        Field(std::string_view n, std::int64_t v) : name{n}, value{v} {}
        Field(std::string_view n, std::string_view v) : name{n}, value{v} {}
        Field(std::string_view n, const std::string& v) : name{n}, value{std::string_view{v}} {}
        Field(std::string_view n, const char* v) : name{n}, value{std::string_view{v}} {}
    };

    explicit LifecycleLog(std::string node, std::FILE* out = nullptr);

    void set_role(std::string_view role);

    void event(std::string_view what, std::initializer_list<Field> fields = {});

    [[nodiscard]] std::uint64_t lines() const;

    [[nodiscard]] static std::string line(std::int64_t time_ms,
                                          std::string_view node,
                                          std::string_view role,
                                          std::string_view what,
                                          std::initializer_list<Field> fields);

private:
    std::string node_;
    std::string role_;
    std::FILE* out_;
    mutable std::mutex mutex_;
    std::uint64_t lines_ = 0;
};

} // namespace oeme::app
