// SPDX-License-Identifier: Apache-2.0
#include "oeme/config/table.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cstdio>
#include <optional>
#include <tuple>
#include <type_traits>
#include <variant>

namespace oeme::config {

std::string_view name_of(SettingClass klass) noexcept {
    switch (klass) {
    case SettingClass::RESTART:
        return "restart";
    case SettingClass::STATE:
        return "state";
    case SettingClass::LIVE:
        return "live";
    }
    return "?";
}

namespace {

std::string real_text(double value) {
    std::array<char, 32> text{};
    const auto done = std::to_chars(text.data(), text.data() + text.size(), value);
    std::string out(text.data(), done.ptr);
    // TOML wants a fraction or an exponent on a float, or it reads an integer.
    if (out.find_first_of(".eEn") == std::string::npos) {
        out += ".0";
    }
    return out;
}

std::string toml_string(std::string_view text) {
    std::string out = "\"";
    for (const char c : text) {
        if (c == '"' || c == '\\') {
            out += '\\';
            out += c;
        } else if (static_cast<unsigned char>(c) < 0x20 || c == 0x7F) {
            std::array<char, 8> escape{};
            static_cast<void>(
                std::snprintf(escape.data(), escape.size(), "\\u%04X", static_cast<unsigned>(c)));
            out += escape.data();
        } else {
            out += c;
        }
    }
    return out + "\"";
}

std::optional<std::int64_t> integer_text(std::string_view text) {
    std::int64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (text.empty() || error != std::errc{} || end != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

std::optional<std::uint64_t> unsigned_text(std::string_view text) {
    int base = 10;
    if (text.starts_with("0x") || text.starts_with("0X")) {
        text.remove_prefix(2);
        base = 16;
    }
    std::uint64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value, base);
    if (text.empty() || error != std::errc{} || end != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

std::optional<double> real_from(std::string_view text) {
    double value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (text.empty() || error != std::errc{} || end != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

/// A range stops at `limit`, so `0-4000000000` cannot allocate billions of entries.
std::optional<std::vector<std::int64_t>> cpu_list(std::string_view text, std::int64_t limit) {
    std::vector<std::int64_t> cpus;
    std::size_t at = 0;
    while (at < text.size()) {
        const std::size_t comma = std::min(text.find(',', at), text.size());
        const std::string_view piece = text.substr(at, comma - at);
        at = comma + 1;
        const std::size_t dash = piece.find('-');
        if (dash == std::string_view::npos) {
            const std::optional<std::int64_t> one = integer_text(piece);
            if (!one || *one < 0) {
                return std::nullopt;
            }
            cpus.push_back(*one);
            continue;
        }
        const std::optional<std::int64_t> from = integer_text(piece.substr(0, dash));
        const std::optional<std::int64_t> to = integer_text(piece.substr(dash + 1));
        if (!from || !to || *from < 0 || *to < *from) {
            return std::nullopt;
        }
        const std::int64_t last = std::min(*to, limit);
        for (std::int64_t cpu = *from; cpu <= last; ++cpu) {
            cpus.push_back(cpu);
        }
        if (*to > limit) {
            cpus.push_back(*to);
        }
    }
    return cpus;
}

std::string_view wanted_of(const RowShape& row, bool textual) {
    switch (row.kind) {
    case SettingKind::BOOL:
        return "true or false";
    case SettingKind::INTEGER:
        return "an integer";
    case SettingKind::UNSIGNED64:
        return textual
                   ? "a 64-bit unsigned number, decimal or 0x and hexadecimal digits"
                   : "a string of a 64-bit unsigned number, decimal or 0x and hexadecimal digits";
    case SettingKind::REAL:
        return "a number";
    case SettingKind::CHOICE:
    case SettingKind::TEXT:
        return "a string";
    case SettingKind::CPUS:
        return textual ? "a CPU list like 8-15,7" : "an array of integers";
    }
    return "?";
}

bool convert_text(const RowShape& row, const std::string& text, SettingValue& out) {
    switch (row.kind) {
    case SettingKind::BOOL:
        if (text == "true" || text == "false") {
            out = text == "true";
            return true;
        }
        return false;
    case SettingKind::INTEGER:
        if (const auto v = integer_text(text)) {
            out = *v;
            return true;
        }
        return false;
    case SettingKind::UNSIGNED64:
        if (const auto v = unsigned_text(text)) {
            out = *v;
            return true;
        }
        return false;
    case SettingKind::REAL:
        if (const auto v = real_from(text)) {
            out = *v;
            return true;
        }
        return false;
    case SettingKind::CHOICE:
    case SettingKind::TEXT:
        out = text;
        return true;
    case SettingKind::CPUS:
        if (auto v = cpu_list(text, row.max)) {
            out = std::move(*v);
            return true;
        }
        return false;
    }
    return false;
}

} // namespace

bool convert(const RowShape& row, const EntryValue& entry, SettingValue& out, std::string& wanted) {
    wanted = std::string{wanted_of(row, entry.textual)};
    if (entry.textual) {
        return convert_text(row, std::get<std::string>(entry.value), out);
    }
    const auto& v = entry.value;
    switch (row.kind) {
    case SettingKind::BOOL:
        if (const bool* b = std::get_if<bool>(&v)) {
            out = *b;
            return true;
        }
        return false;
    case SettingKind::INTEGER:
        if (const std::int64_t* i = std::get_if<std::int64_t>(&v)) {
            out = *i;
            return true;
        }
        return false;
    case SettingKind::UNSIGNED64:
        if (const std::int64_t* i = std::get_if<std::int64_t>(&v); i != nullptr && *i >= 0) {
            out = static_cast<std::uint64_t>(*i);
            return true;
        }
        if (const std::string* s = std::get_if<std::string>(&v)) {
            if (const auto bits = unsigned_text(*s)) {
                out = *bits;
                return true;
            }
        }
        return false;
    case SettingKind::REAL:
        if (const double* d = std::get_if<double>(&v)) {
            out = *d;
            return true;
        }
        if (const std::int64_t* i = std::get_if<std::int64_t>(&v)) {
            out = static_cast<double>(*i);
            return true;
        }
        return false;
    case SettingKind::CHOICE:
    case SettingKind::TEXT:
        if (const std::string* s = std::get_if<std::string>(&v)) {
            out = *s;
            return true;
        }
        return false;
    case SettingKind::CPUS:
        if (const auto* list = std::get_if<std::vector<std::int64_t>>(&v)) {
            out = *list;
            return true;
        }
        return false;
    }
    return false;
}

std::string check_value(const RowShape& row, const SettingValue& value) {
    const auto range = [&] {
        return "[" + std::to_string(row.min) + ", " + std::to_string(row.max) + "]";
    };
    switch (row.kind) {
    case SettingKind::INTEGER: {
        const std::int64_t v = std::get<std::int64_t>(value);
        if (v < row.min || v > row.max) {
            return std::to_string(v) + " is outside " + range();
        }
        const bool power = v > 0 && std::has_single_bit(static_cast<std::uint64_t>(v));
        if (row.constraint == Constraint::POWER_OF_TWO && !power) {
            return std::to_string(v) + " is not a power of two";
        }
        if (row.constraint == Constraint::POWER_OF_TWO_OR_ZERO && v != 0 && !power) {
            return std::to_string(v) + " is neither 0 nor a power of two";
        }
        return {};
    }
    case SettingKind::REAL: {
        const double v = std::get<double>(value);
        if (!(v >= row.real_min && v <= row.real_max)) {
            return real_text(v) + " is outside [" + real_text(row.real_min) + ", "
                   + real_text(row.real_max) + "]";
        }
        return {};
    }
    case SettingKind::CHOICE: {
        const std::string& v = std::get<std::string>(value);
        if (std::ranges::find(row.choices, v) == row.choices.end()) {
            std::string all;
            for (const std::string_view c : row.choices) {
                all.append(all.empty() ? "" : ", ").append(c);
            }
            return "\"" + v + "\" is not one of " + all;
        }
        return {};
    }
    case SettingKind::CPUS:
        for (const std::int64_t c : std::get<std::vector<std::int64_t>>(value)) {
            if (c < row.min || c > row.max) {
                return "CPU " + std::to_string(c) + " is outside " + range();
            }
        }
        return {};
    case SettingKind::BOOL:
    case SettingKind::UNSIGNED64:
    case SettingKind::TEXT:
        return {};
    }
    return {};
}

std::string written(const RowShape& row, const SettingValue& value) {
    switch (row.kind) {
    case SettingKind::BOOL:
        return std::get<bool>(value) ? "true" : "false";
    case SettingKind::INTEGER:
        return std::to_string(std::get<std::int64_t>(value));
    case SettingKind::UNSIGNED64: {
        std::array<char, 17> hex{};
        const auto done =
            std::to_chars(hex.data(), hex.data() + 16, std::get<std::uint64_t>(value), 16);
        return "\"0x" + std::string(hex.data(), done.ptr) + "\"";
    }
    case SettingKind::REAL:
        return real_text(std::get<double>(value));
    case SettingKind::CHOICE:
    case SettingKind::TEXT:
        return toml_string(std::get<std::string>(value));
    case SettingKind::CPUS: {
        std::string out = "[";
        for (const std::int64_t cpu : std::get<std::vector<std::int64_t>>(value)) {
            out.append(out.size() > 1 ? ", " : "").append(std::to_string(cpu));
        }
        return out + "]";
    }
    }
    return {};
}

std::string takes(const RowShape& row) {
    switch (row.kind) {
    case SettingKind::BOOL:
        return "true or false";
    case SettingKind::INTEGER: {
        std::string out = std::to_string(row.min) + " to " + std::to_string(row.max);
        if (!row.unit.empty()) {
            out.append(" ").append(row.unit);
        }
        if (row.constraint == Constraint::POWER_OF_TWO) {
            out += ", a power of two";
        } else if (row.constraint == Constraint::POWER_OF_TWO_OR_ZERO) {
            out += ", 0 or a power of two";
        }
        return out;
    }
    case SettingKind::REAL: {
        std::string out = real_text(row.real_min) + " to " + real_text(row.real_max);
        if (!row.unit.empty()) {
            out.append(" ").append(row.unit);
        }
        return out;
    }
    case SettingKind::UNSIGNED64:
        return "a 64-bit unsigned number, as a string";
    case SettingKind::CHOICE: {
        std::string out = "one of ";
        for (const std::string_view c : row.choices) {
            out.append(out.size() > 7 ? ", " : "").append(c);
        }
        return out;
    }
    case SettingKind::TEXT:
        return "a string";
    case SettingKind::CPUS:
        return "a list of CPUs, " + std::to_string(row.min) + " to " + std::to_string(row.max);
    }
    return {};
}

std::string environment_name(const RowShape& row) {
    std::string name = "OEME_";
    for (const char c : row.path) {
        name += c == '.' ? '_' : static_cast<char>(c >= 'a' && c <= 'z' ? c - 'a' + 'A' : c);
    }
    return name;
}

void ErrorList::add(const Entry& at, std::string_view path, std::string_view what) {
    errors_.push_back({at.rank, at.line, at.column,
                       at.where + ": " + std::string{path} + ": " + std::string{what}});
}

void ErrorList::add_at_key(const Entry& at, std::string_view path, std::string_view what) {
    errors_.push_back({at.rank, at.key_line, at.key_column,
                       at.key_where() + ": " + std::string{path} + ": " + std::string{what}});
}

std::string Entry::key_where() const {
    if (rank != 0) {
        return where;
    }
    const std::size_t colon = where.rfind(':', where.rfind(':') - 1);
    return where.substr(0, colon) + ":" + std::to_string(key_line) + ":"
           + std::to_string(key_column);
}

void ErrorList::add(std::uint32_t rank,
                    std::uint32_t line,
                    std::uint32_t column,
                    std::string text) {
    errors_.push_back({rank, line, column, std::move(text)});
}

void ErrorList::move_to(std::vector<std::string>& out) {
    std::ranges::stable_sort(errors_, {},
                             [](const Error& e) { return std::tuple{e.rank, e.line, e.column}; });
    for (Error& e : errors_) {
        out.push_back(std::move(e.text));
    }
    errors_.clear();
}

bool set_entry(std::string_view assignment, std::uint32_t order, Entry& out, std::string& error) {
    const std::size_t equals = assignment.find('=');
    if (equals == std::string_view::npos || equals == 0) {
        error = "--set " + std::string{assignment} + ": wants path=value";
        return false;
    }
    out = Entry{};
    out.path = std::string{assignment.substr(0, equals)};
    out.value.value = std::string{assignment.substr(equals + 1)};
    out.value.type_name = "text";
    out.value.textual = true;
    out.where = "--set";
    out.rank = 2;
    out.line = order;
    out.key_line = order;
    return true;
}

namespace detail {

void comment(std::string& out, std::string_view text, std::size_t width) {
    std::string line = "#";
    std::size_t at = 0;
    while (at < text.size()) {
        const std::size_t space = std::min(text.find(' ', at), text.size());
        const std::string_view word = text.substr(at, space - at);
        at = space + 1;
        if (line.size() > 1 && line.size() + 1 + word.size() > width) {
            out.append(line).append("\n");
            line = "#";
        }
        line.append(" ").append(word);
    }
    out.append(line).append("\n");
}

bool is_set(const SettingValue& value) noexcept {
    return std::visit(
        [](const auto& v) -> bool {
            using V = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<V, std::string>
                          || std::is_same_v<V, std::vector<std::int64_t>>) {
                return !v.empty();
            } else if constexpr (std::is_same_v<V, double>) {
                return v < 0.0 || v > 0.0;
            } else {
                return v != V{};
            }
        },
        value);
}

std::string markdown_row(const RowShape& row, const SettingValue& value, bool environment) {
    const auto cell = [](std::string text) {
        std::string out;
        for (const char c : text) {
            out += c == '|' ? std::string{"\\|"} : std::string(1, c);
        }
        return out;
    };
    return "| `" + std::string{row.path} + "` | " + std::string{name_of(row.klass)} + " | `"
           + cell(written(row, value)) + "` | " + cell(takes(row)) + " | "
           + (environment ? "`" + environment_name(row) + "` | " : std::string{})
           + cell(std::string{row.description}) + " |\n";
}

} // namespace detail

} // namespace oeme::config
