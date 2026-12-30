// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/lifecycle_log.hpp"

#include <chrono>
#include <ctime>

namespace oeme::app {

namespace {

void quoted(std::string& out, std::string_view text) {
    out += '"';
    for (const char c : text) {
        switch (c) {
        case '"':
            out += "\\\"";
            break;
        case '\\':
            out += "\\\\";
            break;
        case '\n':
            out += "\\n";
            break;
        case '\r':
            out += "\\r";
            break;
        case '\t':
            out += "\\t";
            break;
        default:
            if (static_cast<unsigned char>(c) < 0x20) {
                constexpr std::string_view kHex = "0123456789abcdef";
                out += "\\u00";
                out += kHex[static_cast<unsigned char>(c) >> 4];
                out += kHex[static_cast<unsigned char>(c) & 0xF];
            } else {
                out += c;
            }
        }
    }
    out += '"';
}

std::string utc(std::int64_t time_ms) {
    const std::time_t seconds = time_ms / 1000;
    std::tm parts{};
    gmtime_r(&seconds, &parts);
    char text[32];
    const std::size_t n = std::strftime(text, sizeof(text), "%Y-%m-%dT%H:%M:%S", &parts);
    char millis[8];
    std::snprintf(millis, sizeof(millis), ".%03dZ", static_cast<int>(time_ms % 1000));
    return std::string{text, n} + millis;
}

} // namespace

LifecycleLog::LifecycleLog(std::string node, std::FILE* out) : node_{std::move(node)}, out_{out} {}

void LifecycleLog::set_role(std::string_view role) {
    const std::lock_guard lock{mutex_};
    role_ = std::string{role};
}

std::string LifecycleLog::line(std::int64_t time_ms,
                               std::string_view node,
                               std::string_view role,
                               std::string_view what,
                               std::initializer_list<Field> fields) {
    std::string out = "{\"time\":";
    quoted(out, utc(time_ms));
    out += ",\"node\":";
    quoted(out, node);
    out += ",\"role\":";
    quoted(out, role);
    out += ",\"event\":";
    quoted(out, what);
    for (const Field& field : fields) {
        out += ',';
        quoted(out, field.name);
        out += ':';
        if (const auto* number = std::get_if<std::int64_t>(&field.value)) {
            out += std::to_string(*number);
        } else {
            quoted(out, std::get<std::string_view>(field.value));
        }
    }
    out += "}\n";
    return out;
}

void LifecycleLog::event(std::string_view what, std::initializer_list<Field> fields) {
    const std::int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                                 .count();
    const std::lock_guard lock{mutex_};
    const std::string text = line(now, node_, role_, what, fields);
    std::FILE* out = out_ != nullptr ? out_ : stderr;
    std::fwrite(text.data(), 1, text.size(), out);
    std::fflush(out);
    ++lines_;
}

std::uint64_t LifecycleLog::lines() const {
    const std::lock_guard lock{mutex_};
    return lines_;
}

} // namespace oeme::app
